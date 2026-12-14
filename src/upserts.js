/**
 * upserts.js —— 四张镜像表的**批量** UPSERT 语句。
 *
 * ── 为什么要有这个文件 ───────────────────────────────────────────────────────
 *
 * 原来的写法是 `for (const row of rows) await pgClient.query(INSERT ...)`，
 * 一行一次往返。2026-09-09 实测（本机 → Azure PostgreSQL `aquariuspgdb`）：
 *
 *     PG 单次往返                       16.87 ms
 *     逐行 UPSERT 2000 行               34.5 秒   → 折算 3.2 万行 ≈ 551 秒（9 分钟）
 *     一条 jsonb_to_recordset 写 2000 行  28 ms   → 折算 3.2 万行 ≈ 0.44 秒
 *                                                  快 1253 倍
 *
 * 而源库全量读四张表只要 1.5 秒 —— 瓶颈完全在往返次数上，不在数据量。
 * 9 分钟的单轮耗时塞不进原来的 2 分钟调度周期（index.js 的 isRunning 保护会让它
 * 连续跳过周期，实际间隔变成 10 分钟左右）。
 *
 * ⚠️ 本地 Docker 容器的往返是 0.1 ms 级别，3.2 万次只要十几秒 —— **排练测不出
 *    这个问题**。这类问题只有对着真实延迟的库才会暴露。
 *
 * ── 为什么用 jsonb_to_recordset 而不是 unnest ────────────────────────────────
 *
 * `unnest($1::int[], $2::text[], …)` 需要每列一个数组，但 users.roles /
 * controllers.tags 本身就是**数组列** —— unnest 会把
 * 它们拍平，表达不了"每行一个数组"。JSON 天然支持嵌套，而且只需要一个参数。
 *
 * 数组列在 SQL 里用 `ARRAY(SELECT jsonb_array_elements_text(x.col))` 还原。
 * ⚠️ 空数组 `[]` 会得到 `{}`（空数组）而不是 NULL —— 必须如此，因为逐行写法
 *    产出的就是 `{}`（生产数据里 5613 行 tags 都是 `{}`）。
 *    两者不一致会让每轮同步都误判为"有变化"。
 *
 * ── DO UPDATE 的 WHERE 子句 ─────────────────────────────────────────────────
 *
 * 每条语句都带 `WHERE (…) IS DISTINCT FROM (…)`：**没有变化的行完全不写**。
 * 否则每轮把 3.2 万行重写一遍，WAL 与表膨胀之外，`rows_written` 这个观测指标
 * 也就没有意义了。
 *
 * users / controllers / user_controller_assignments 的 WHERE 还多一个
 * `sync_source <> 'mssql' OR …`：Pro 双写的 'pro' 行即使字段完全一致，也要被
 * 改回 'mssql'，否则源库以后删了它，孤儿清理永远删不到（不变式 I2）。
 *
 * users 的两个 Pro 独有 / 双源字段（2026-10-15）：
 *   · avatar_url —— Pro 独有（Q18），只在 INSERT 时给值（NULL），DO UPDATE 不碰。
 *   · last_login_at —— Pro 登录只写 PG（Q19），所以取**两边较晚者**：
 *     `GREATEST(users.last_login_at, EXCLUDED.last_login_at)`。源值已在 sync 里由
 *     墙上时间换算成真时刻（derive.wallClockToInstant），否则老库的值永远快 10 小时。
 *
 * 🗑️ 2026-12-07（第 ⑤ 步）：`managed_company_ids` 整列已不再同步。
 *    它曾经是 INSERT 有、DO UPDATE 刻意没有的那个特例（不变式 I3）。
 *    manager 判定已切到 Pro 独有的 `user_role_assignments`，列本身由
 *    migrations/009 删掉。sqltopg 从此完全不知道 manager 是怎么回事。
 *
 * ── 🔴 加一列必须改五处，漏一处就静默失效 ───────────────────────────────────
 *
 * 变更检测的列表是**手写**的，PG 不会提醒你漏了谁。新增一列要同时改：
 *
 *   ① INSERT 的列名表            ② SELECT 的 x.<col>
 *   ③ jsonb_to_recordset 的列定义 ④ ON CONFLICT DO UPDATE SET
 *   ⑤ `IS DISTINCT FROM` 的**两个元组**  ← 最容易漏的就是这一条
 *
 * 漏掉 ⑤ 的后果是：列加了、DO UPDATE 里也写了，但只要行的其他列没变，
 * WHERE 就判定"无变化"而整行跳过 —— **这一列永远不会更新，且不报任何错**。
 * 新装的环境因为走 INSERT 分支反而是对的，于是只有生产会错。
 * （2026-11-27 改 CompanyId 能在 61 秒内同步过来，正是因为它在元组里。）
 *
 * 还要同步改 sync-simple.js 的 SELECT + payload、migration-*.js 的一次性迁移
 * （不变式 I1：两条路径必须产出完全一致的结果），以及 initDatabase.js 的建表语句
 * —— 否则下次 init-db 重建后这一列又没了。生产上加列走 migrations/，不要跑 init-db。
 */

/** 一次 statement 塞多少行。1000 行的 JSON 约 300 KB，足够小、又把往返压到个位数。 */
export const CHUNK_SIZE = 1000;

/**
 * 分批执行一条批量 UPSERT，返回**实际写入**的行数（未变化的行不计入）。
 *
 * @param {import('pg').PoolClient} pgClient  必须是持有事务的那个 client
 * @param {string} sql   本模块导出的语句之一，只接受一个 $1 = JSON 数组
 * @param {object[]} rows
 */
export async function upsertChunked(pgClient, sql, rows, chunkSize = CHUNK_SIZE) {
    let written = 0;
    for (let i = 0; i < rows.length; i += chunkSize) {
        const chunk = rows.slice(i, i + chunkSize);
        const res = await pgClient.query(sql, [JSON.stringify(chunk)]);
        written += res.rowCount;
    }
    return written;
}

// ─── companies ────────────────────────────────────────────────────────────────

export const UPSERT_COMPANIES = `
INSERT INTO companies
  (company_id, name, phone, email, logo_url, activated, created_at, updated_at)
SELECT x.company_id, x.name, x.phone, x.email, x.logo_url,
       x.activated, x.created_at, x.updated_at
  FROM jsonb_to_recordset($1::jsonb) AS x(
    company_id int, name varchar, phone varchar, email varchar,
    logo_url varchar, activated boolean,
    created_at timestamptz, updated_at timestamptz
  )
ON CONFLICT (company_id) DO UPDATE SET
  name       = EXCLUDED.name,
  phone      = EXCLUDED.phone,
  email      = EXCLUDED.email,
  logo_url   = EXCLUDED.logo_url,
  activated  = EXCLUDED.activated,
  updated_at = EXCLUDED.updated_at
WHERE (companies.name, companies.phone, companies.email,
       companies.logo_url, companies.activated, companies.updated_at)
  IS DISTINCT FROM
      (EXCLUDED.name, EXCLUDED.phone, EXCLUDED.email,
       EXCLUDED.logo_url, EXCLUDED.activated, EXCLUDED.updated_at)
`;

// ─── users ────────────────────────────────────────────────────────────────────

export const UPSERT_USERS = `
INSERT INTO users (
  user_id, company_id, email, email_verified, mobile, mobile_verified,
  name, user_name, password_hash, avatar_url, jw_code, production,
  roles, activated, mfa_channel, mfa_enabled,
  last_login_at, created_at, updated_at
)
SELECT
  x.user_id, x.company_id, x.email, x.email_verified, x.mobile, x.mobile_verified,
  x.name, x.user_name, x.password_hash, x.avatar_url, x.jw_code, x.production,
  ARRAY(SELECT jsonb_array_elements_text(x.roles))::varchar[],
  x.activated, x.mfa_channel, x.mfa_enabled,
  x.last_login_at, x.created_at, x.updated_at
  FROM jsonb_to_recordset($1::jsonb) AS x(
    user_id int, company_id int, email varchar, email_verified boolean,
    mobile varchar, mobile_verified boolean, name varchar, user_name varchar,
    password_hash varchar,
    avatar_url varchar, jw_code varchar, production boolean,
    roles jsonb,
    activated boolean, mfa_channel smallint, mfa_enabled boolean,
    last_login_at timestamptz, created_at timestamptz, updated_at timestamptz
  )
ON CONFLICT (user_id) DO UPDATE SET
  company_id      = EXCLUDED.company_id,
  email           = EXCLUDED.email,
  email_verified  = EXCLUDED.email_verified,
  mobile          = EXCLUDED.mobile,
  mobile_verified = EXCLUDED.mobile_verified,
  name            = EXCLUDED.name,
  user_name       = EXCLUDED.user_name,
  password_hash   = EXCLUDED.password_hash,
  jw_code         = EXCLUDED.jw_code,
  production      = EXCLUDED.production,
  roles           = EXCLUDED.roles,
  activated       = EXCLUDED.activated,
  mfa_channel     = EXCLUDED.mfa_channel,
  mfa_enabled     = EXCLUDED.mfa_enabled,
  last_login_at   = GREATEST(users.last_login_at, EXCLUDED.last_login_at),
  updated_at      = EXCLUDED.updated_at,
  sync_source     = 'mssql'
WHERE users.sync_source <> 'mssql'
   OR (users.company_id, users.email, users.email_verified, users.mobile,
       users.mobile_verified, users.name, users.user_name, users.password_hash,
       users.jw_code, users.production, users.roles, users.activated,
       users.mfa_channel, users.mfa_enabled,
       users.last_login_at, users.updated_at)
  IS DISTINCT FROM
      (EXCLUDED.company_id, EXCLUDED.email, EXCLUDED.email_verified, EXCLUDED.mobile,
       EXCLUDED.mobile_verified, EXCLUDED.name, EXCLUDED.user_name, EXCLUDED.password_hash,
       EXCLUDED.jw_code, EXCLUDED.production, EXCLUDED.roles, EXCLUDED.activated,
       EXCLUDED.mfa_channel, EXCLUDED.mfa_enabled,
       GREATEST(users.last_login_at, EXCLUDED.last_login_at), EXCLUDED.updated_at)
`;

// ─── controllers ──────────────────────────────────────────────────────────────

export const UPSERT_CONTROLLERS = `
INSERT INTO controllers (
  unit_id, serial_no, sim_card_no, comm_types, owner_user_id, company_id,
  system_id, system_type, model_code, timezone_id, production_status,
  activated, send_sms_alarm, send_email_alarm,
  created_at, updated_at, creator, tags, billing_email,
  bar_code, po_number, accessory_serial_numbers
)
SELECT
  x.unit_id, x.serial_no, x.sim_card_no,
  ARRAY(SELECT jsonb_array_elements_text(x.comm_types))::varchar[],
  x.owner_user_id, x.company_id,
  x.system_id, x.system_type, x.model_code, x.timezone_id, x.production_status,
  x.activated, x.send_sms_alarm, x.send_email_alarm,
  x.created_at, x.updated_at, x.creator,
  ARRAY(SELECT jsonb_array_elements_text(x.tags))::text[],
  x.billing_email,
  x.bar_code, x.po_number,
  ARRAY(SELECT jsonb_array_elements_text(x.accessory_serial_numbers))::text[]
  FROM jsonb_to_recordset($1::jsonb) AS x(
    unit_id int, serial_no int, sim_card_no varchar, comm_types jsonb,
    owner_user_id int, company_id int,
    system_id varchar, system_type varchar, model_code varchar,
    timezone_id varchar, production_status int, activated boolean,
    send_sms_alarm boolean, send_email_alarm boolean,
    created_at timestamptz, updated_at timestamptz, creator varchar,
    tags jsonb, billing_email varchar,
    bar_code varchar, po_number varchar, accessory_serial_numbers jsonb
  )
ON CONFLICT (unit_id) DO UPDATE SET
  serial_no         = EXCLUDED.serial_no,
  sim_card_no       = EXCLUDED.sim_card_no,
  comm_types        = EXCLUDED.comm_types,
  owner_user_id     = EXCLUDED.owner_user_id,
  company_id        = EXCLUDED.company_id,
  system_id         = EXCLUDED.system_id,
  system_type       = EXCLUDED.system_type,
  model_code        = EXCLUDED.model_code,
  timezone_id       = EXCLUDED.timezone_id,
  production_status = EXCLUDED.production_status,
  activated         = EXCLUDED.activated,
  send_sms_alarm    = EXCLUDED.send_sms_alarm,
  send_email_alarm  = EXCLUDED.send_email_alarm,
  updated_at        = EXCLUDED.updated_at,
  creator           = EXCLUDED.creator,
  tags              = EXCLUDED.tags,
  billing_email     = EXCLUDED.billing_email,
  bar_code          = EXCLUDED.bar_code,
  po_number         = EXCLUDED.po_number,
  accessory_serial_numbers = EXCLUDED.accessory_serial_numbers,
  sync_source       = 'mssql'
WHERE controllers.sync_source <> 'mssql'
   OR (controllers.serial_no, controllers.sim_card_no,
       controllers.comm_types, controllers.owner_user_id,
       controllers.company_id, controllers.system_id,
       controllers.system_type, controllers.model_code, controllers.timezone_id,
       controllers.production_status,
       controllers.activated,
       controllers.send_sms_alarm, controllers.send_email_alarm,
       controllers.updated_at, controllers.creator,
       controllers.tags, controllers.billing_email, controllers.bar_code,
       controllers.po_number, controllers.accessory_serial_numbers)
  IS DISTINCT FROM
      (EXCLUDED.serial_no, EXCLUDED.sim_card_no,
       EXCLUDED.comm_types, EXCLUDED.owner_user_id,
       EXCLUDED.company_id, EXCLUDED.system_id,
       EXCLUDED.system_type, EXCLUDED.model_code, EXCLUDED.timezone_id,
       EXCLUDED.production_status,
       EXCLUDED.activated,
       EXCLUDED.send_sms_alarm, EXCLUDED.send_email_alarm,
       EXCLUDED.updated_at, EXCLUDED.creator,
       EXCLUDED.tags, EXCLUDED.billing_email, EXCLUDED.bar_code,
       EXCLUDED.po_number, EXCLUDED.accessory_serial_numbers)
`;

// ─── user_controller_assignments ──────────────────────────────────────────────

export const UPSERT_ASSIGNMENTS = `
INSERT INTO user_controller_assignments
  (user_id, unit_id, permission, send_sms_alarm, send_email_alarm)
SELECT x.user_id, x.unit_id, x.permission, x.send_sms_alarm, x.send_email_alarm
  FROM jsonb_to_recordset($1::jsonb) AS x(
    user_id int, unit_id int, permission smallint,
    send_sms_alarm boolean, send_email_alarm boolean
  )
ON CONFLICT (user_id, unit_id) DO UPDATE SET
  permission       = EXCLUDED.permission,
  send_sms_alarm   = EXCLUDED.send_sms_alarm,
  send_email_alarm = EXCLUDED.send_email_alarm,
  sync_source      = 'mssql'
WHERE user_controller_assignments.sync_source <> 'mssql'
   OR (user_controller_assignments.permission,
       user_controller_assignments.send_sms_alarm,
       user_controller_assignments.send_email_alarm)
  IS DISTINCT FROM
      (EXCLUDED.permission, EXCLUDED.send_sms_alarm, EXCLUDED.send_email_alarm)
`;

// ─── admin_controller_notes ───────────────────────────────────────────────────

/**
 * 内部备注：ControllerInfo.Notes 按 '-->' 拆出来的每一段一行。
 *
 * 自然键 (source, source_id, source_seq) = ('controller_info_notes', UnitId, 段序号)。
 * 段序号是**过滤后的稠密序号**（见 derive.parseControllerNotes），新备注一律追加
 * 在末尾，所以已有段的序号不会移动 —— 否则每轮同步都会把整台设备的备注重写一遍。
 *
 * ⚠️ created_at **不在 DO UPDATE 里**。它取的是设备建档日期（源列没有逐段的时间），
 *    每台设备所有段都一样；放进更新列只会在源库那一行被动过时无谓地重写。
 */
export const UPSERT_ADMIN_CONTROLLER_NOTES = `
INSERT INTO admin_controller_notes
  (unit_id, body, occurred_on, created_by, created_at, source, source_id, source_seq)
SELECT x.unit_id, x.body, x.occurred_on, x.created_by, x.created_at,
       'controller_info_notes', x.source_id, x.source_seq
  FROM jsonb_to_recordset($1::jsonb) AS x(
    unit_id int, body text, occurred_on date, created_by int,
    created_at timestamptz, source_id int, source_seq smallint
  )
ON CONFLICT (source, source_id, source_seq) WHERE source_id IS NOT NULL
DO UPDATE SET
  unit_id     = EXCLUDED.unit_id,
  body        = EXCLUDED.body,
  occurred_on = EXCLUDED.occurred_on,
  created_by  = EXCLUDED.created_by
WHERE (admin_controller_notes.unit_id, admin_controller_notes.body,
       admin_controller_notes.occurred_on, admin_controller_notes.created_by)
  IS DISTINCT FROM
      (EXCLUDED.unit_id, EXCLUDED.body, EXCLUDED.occurred_on, EXCLUDED.created_by)
`;

/**
 * 源库里某台设备的备注变短（段数减少）时，把尾部多出来的行删掉。
 *
 * $1 是 [{source_id, keep}, …] —— 每台设备保留几段。**必须把段数为 0 的设备也
 * 传进来**，否则"备注被整段清空"这种情况永远删不掉。
 *
 * 只动 source='controller_info_notes' 的行：应用自己写的 source='manual' 行
 * source_id 为 NULL，匹配不上，碰不到。
 */
export const PRUNE_ADMIN_CONTROLLER_NOTES = `
DELETE FROM admin_controller_notes a
 USING jsonb_to_recordset($1::jsonb) AS k(source_id int, keep int)
 WHERE a.source = 'controller_info_notes'
   AND a.source_id  = k.source_id
   AND a.source_seq >= k.keep
`;
