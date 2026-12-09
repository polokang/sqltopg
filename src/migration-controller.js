/**
 * migration-controller.js
 *
 * Migrate controllers: SQL Server (AquariusEmailDB) → PostgreSQL (AquariusPG)
 *
 * Source : AquariusEmailDB.dbo.ControllerInfo  (LEFT JOIN UserInfomation → 公司与账单邮箱)
 * Target : PostgreSQL public.controllers
 *
 * 命名规范：Aquareporter-pro/docs/migration/05-pg-naming-convention.md（snake_case）
 * 目标 schema：src/initDatabase.js
 *
 * Column mapping:
 *   c.UnitId            → unit_id
 *   c.SerialNo          → serial_no
 *   c.SIMCardNo         → sim_card_no / comm_types  （拆两列，见 deriveCommType）
 *   c.AccManagerId      → owner_user_id
 *   c.CompanyId         → company_id         设备自己的公司（"由哪家公司管理"）
 *   c.SystemID          → system_id          (NOT NULL)
 *   c.FirmwareVersion   → system_type        (装的是设备功能类型 CT/PRO/SP，不是固件版本)
 *   c.ControllerModel   → model_code         (去填充 / 大写 / 别名 / 占位文本→NULL)
 *   c.LinuxTimeZoneId   → timezone_id
 *   c.ProductionStatus  → production_status  (旧列名叫 "Status"，语义已正名)
 *   c.Activated         → activated
 *   c.SendSMSAlarm      → send_sms_alarm     🆕 Owner 本人的告警开关（可空 BIT → false）
 *   c.SendEmailAlarm    → send_email_alarm   🆕 Pro 里只读；改开关要去老站 / adminpage
 *   c.DateCreated       → created_at         (NOT NULL)
 *   c.DateLastUpdate    → updated_at         (NOT NULL；源列可空，空则回退到 DateCreated)
 *   c.SiteLocation      → creator            (⚠️ 装的是建档人 Andrew/Vish/…，不是站点位置)
 *   c.Suburb            → tags               (按 "," 拆成数组)
 *   u.Email             → billing_email      ⚠️ 派生值，源库没有这一列（O3）
 *   c.Barcode           → bar_code
 *   c.CustPO            → po_number
 *   c.Serials           → accessory_serial_numbers (按空白/逗号切成数组)
 *   c.Notes             → **不进 controllers** —— 按 '-->' 拆进 admin_controller_notes，
 *                          由 sync-simple.js 的 syncAdminRecords 负责（见 derive.parseControllerNotes）

 *
 * ✅ O2 / 台账 R-003 已修（2026-09-09）：
 *    company_id 改取 `c.CompanyId`（设备自己的公司），不再取 Owner 所属公司。
 *    依据是 David Grevell 的权限模型邮件 —— `ControllerInfo.companyId` 的语义就是
 *    "这台设备由哪家公司管理"，而它正是 Manager 权限的判据
 *    （`user_role_assignments` 里 manager 被授权的公司）。生产数据里两者有 223 台不同，取错会让
 *    Pro 与老站的 Manager 可见范围不一致。
 *
 *    保留 LEFT JOIN UserInfomation 只为取 billing_email（Owner 的邮箱）。
 *
 * ⚠️ billing_email 仍是**派生值** —— SQL Server 的 dbo.ControllerInfo 没有这一列。
 *    按邮件它应该是 ControllerInfo 上的一个真列（"just an email address, doesn't
 *    require a user to be created"）。加列前 Pro 改了这个字段会被同步覆盖回
 *    Owner 邮箱。见台账 R-004。
 *
 * Run:
 *   node src/migration-controller.js
 */

import dotenv from 'dotenv';
import { Pool } from 'pg';
import sql from 'mssql';
import { startProgress } from './progress.js';
import { deriveCommType, deriveControllerModel, nullIfBlank, parseSerials, parseTags, toBool } from './derive.js';
import { getSqlServerConfig, getPostgresUrl } from './dbConfig.js';

dotenv.config();

// ─── PostgreSQL connection ────────────────────────────────────────────────────

const pgPool = new Pool({
  connectionString: getPostgresUrl(),
  ssl: { rejectUnauthorized: false },
});

// ─── SQL Server connection ────────────────────────────────────────────────────

const { cfg: sqlConfig, srcDb: SRC_DB } = getSqlServerConfig();

// ─── Helpers ──────────────────────────────────────────────────────────────────

/**
 * system_id / created_at 在目标表上是 NOT NULL，而源库对应列可空
 * （DateCreated 按 Prisma schema 是 NOT NULL，这里一并兜住，免得哪天源库放宽了约束
 *  就变成难查的运行时错误）。
 *
 * 有空值就先报清楚再退出，而不是让 pg 抛一句只有列名的 not-null violation。
 *
 * ⚠️ updated_at 不在这里检查 —— 源列 DateLastUpdate 本来就可空，插入时回退到
 *    DateCreated（语义：从未更新过的设备，updated_at = created_at）。
 *    注意不能靠目标列的 DEFAULT NOW() 兜底：**显式传 NULL 不会触发 DEFAULT**，
 *    只有整列省略才会。2026-09-08 的排练就是在这里炸的。
 */
function checkRequiredColumns(rows) {
  // ⚠️ SIMCardNo 曾经也在这里 —— 目标列 sim_card_no 改成可空后它不再是必填项。
  //    它的值现在由 deriveCommType 拆进 sim_card_no / comm_types，
  //    为空是合法的（= 通信方式 none）。
  const bad = rows.filter((r) => r.SystemID == null || r.DateCreated == null);
  if (bad.length === 0) return;

  console.error(`\n✗ ${bad.length} 台设备的 SystemID / DateCreated 为空，而目标列是 NOT NULL：`);
  console.error('  UnitId\t\tSystemID\t\tDateCreated');
  console.error('  ' + '-'.repeat(72));
  for (const r of bad.slice(0, 50)) {
    console.error(
      `  ${r.UnitId}\t\t${r.SystemID ?? '<空>'}\t\t${r.DateCreated ?? '<空>'}`,
    );
  }
  if (bad.length > 50) console.error(`  …还有 ${bad.length - 50} 行`);
  console.error('\n两种处置：① 在 SQL Server 上补齐这些值；② 确认这些设备是废弃记录，');
  console.error('在本脚本的 SELECT 里过滤掉。不要在这里默默填空串 —— 那会让废数据看起来正常。');
  throw new Error(`${bad.length} row(s) violate NOT NULL — aborted before writing anything.`);
}

// ─── Migration ────────────────────────────────────────────────────────────────

async function migrateControllers(pgClient) {
  console.log('Connecting to SQL Server…');
  const sqlPool = await sql.connect(sqlConfig);
  console.log(`✓ Connected: ${sqlConfig.server}/${sqlConfig.database}`);

  // LEFT JOIN UserInfomation：从 AccManagerId 解析出公司与账单邮箱
  const result = await sqlPool.request().query(`
    SELECT
      c.[UnitId],
      c.[SerialNo],
      c.[SIMCardNo],
      c.[AccManagerId],
      c.[CompanyId],
      c.[SystemID],
      c.[FirmwareVersion],
      c.[ControllerModel],
      c.[LinuxTimeZoneId],
      c.[ProductionStatus],
      c.[Activated],
      c.[SendSMSAlarm],
      c.[SendEmailAlarm],
      c.[DateCreated],
      c.[DateLastUpdate],
      c.[SiteLocation],
      c.[Suburb],
      u.[Email]     AS BillingEmail,
      c.[Barcode],
      c.[CustPO],
      c.[Serials]
    FROM  ${SRC_DB}.dbo.ControllerInfo     c
    LEFT JOIN ${SRC_DB}.dbo.UserInfomation u
           ON u.[UserId] = c.[AccManagerId]
  `);

  const rows = result.recordset;
  console.log(`✓ Read ${rows.length} rows from ControllerInfo`);
  await sqlPool.close();

  if (rows.length === 0) {
    console.log('⚠ No rows to migrate.');
    return;
  }

  checkRequiredColumns(rows);

  // 先 drop 外键：users / companies 里未必覆盖 ControllerInfo 出现的每个值。
  // 插完后诊断孤儿，再 restore（见本函数末尾）。
  await pgClient.query(`
    ALTER TABLE controllers
      DROP CONSTRAINT IF EXISTS controllers_owner_user_id_fkey,
      DROP CONSTRAINT IF EXISTS controllers_company_id_fkey;
  `);
  console.log('✓ Temporarily dropped controllers FK constraints');

  let inserted = 0;
  const progress = startProgress(rows.length, 'controllers  ');

  for (const row of rows) {
    const comm = deriveCommType(row.SIMCardNo);

    await pgClient.query(
      `INSERT INTO controllers (
         unit_id,
         serial_no,
         sim_card_no,
         comm_types,
         owner_user_id,
         company_id,
         system_id,
         system_type,
         model_code,
         timezone_id,
         production_status,
         activated,
         send_sms_alarm,
         send_email_alarm,
         created_at,
         updated_at,
         creator,
         tags,
         billing_email,
         bar_code,
         po_number,
         accessory_serial_numbers
       )
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)`,
      [
        row.UnitId,
        row.SerialNo         || null,
        comm.simCardNo,                                 // 只在真的填了卡号时有值
        comm.commTypes,                                 // 数组：wifi / ethernet / sim / modem_no_sim / none / other
        row.AccManagerId     || null,                   // owner_user_id
        row.CompanyId        || null,                   // 设备自己的公司（R-003 已修）
        row.SystemID,
        nullIfBlank(row.FirmwareVersion),               // system_type（旧名 FirmwareVersion）
        deriveControllerModel(row.ControllerModel),     // model_code（去填充/大写/别名/占位→NULL）
        row.LinuxTimeZoneId  || null,                   // timezone_id
        row.ProductionStatus ?? null,                   // production_status
        toBool(row.Activated),
        toBool(row.SendSMSAlarm),                       // send_sms_alarm（Owner 本人的开关，可空 BIT → false）
        toBool(row.SendEmailAlarm),                     // send_email_alarm
        row.DateCreated,                                // created_at（NOT NULL，已在前置检查兜住）
        row.DateLastUpdate || row.DateCreated,          // updated_at（NOT NULL，源列可空则回退）
        nullIfBlank(row.SiteLocation),                  // creator（建档人，不是站点位置）
        parseTags(row.Suburb),                          // tags
        row.BillingEmail     || null,                   // billing_email（派生，见 O3）
        row.Barcode          || null,                   // bar_code
        row.CustPO           || null,                   // po_number
        parseSerials(row.Serials),                      // accessory_serial_numbers（按空白/逗号切成数组）
      ],
    );
    inserted++;
    progress.tick();
  }
  progress.done();

  console.log(`✓ Inserted : ${inserted}`);

  // ── 恢复外键前先诊断孤儿引用 ────────────────────────────────────────────────
  const orphanCompany = await pgClient.query(`
    SELECT c.unit_id, c.company_id
      FROM controllers c
     WHERE c.company_id IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM companies p WHERE p.company_id = c.company_id)
     ORDER BY c.company_id;
  `);
  if (orphanCompany.rows.length > 0) {
    console.warn(`\n⚠ ${orphanCompany.rows.length} 行 controllers 的 company_id 在 companies 里找不到：`);
    console.warn('  unit_id\t\tcompany_id');
    console.warn('  ' + '-'.repeat(36));
    for (const r of orphanCompany.rows) {
      console.warn(`  ${r.unit_id}\t\t${r.company_id}`);
    }
  }

  const orphanOwner = await pgClient.query(`
    SELECT c.unit_id, c.owner_user_id
      FROM controllers c
     WHERE c.owner_user_id IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM users u WHERE u.user_id = c.owner_user_id)
     ORDER BY c.owner_user_id;
  `);
  if (orphanOwner.rows.length > 0) {
    console.warn(`\n⚠ ${orphanOwner.rows.length} 行 controllers 的 owner_user_id 在 users 里找不到：`);
    console.warn('  unit_id\t\towner_user_id');
    console.warn('  ' + '-'.repeat(36));
    for (const r of orphanOwner.rows) {
      console.warn(`  ${r.unit_id}\t\t${r.owner_user_id}`);
    }
  }

  if (orphanCompany.rows.length > 0 || orphanOwner.rows.length > 0) {
    throw new Error(
      `Cannot restore FK constraints: found ${orphanCompany.rows.length} orphaned company_id(s) ` +
      `and ${orphanOwner.rows.length} orphaned owner_user_id(s). See details above.`,
    );
  }

  // 恢复外键（ON DELETE SET NULL，与 initDatabase.js 一致）
  await pgClient.query(`
    ALTER TABLE controllers
      ADD CONSTRAINT controllers_owner_user_id_fkey
        FOREIGN KEY (owner_user_id) REFERENCES users(user_id)        ON DELETE SET NULL,
      ADD CONSTRAINT controllers_company_id_fkey
        FOREIGN KEY (company_id)    REFERENCES companies(company_id) ON DELETE SET NULL;
  `);
  console.log('✓ Restored controllers FK constraints');
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function run() {
  const pgClient = await pgPool.connect();

  try {
    await pgClient.query('BEGIN');
    await migrateControllers(pgClient);
    await pgClient.query('COMMIT');

    console.log('\n✓ migration-controller completed.');
    console.log('Next: node src/migration-assignment.js');
  } catch (err) {
    await pgClient.query('ROLLBACK').catch(() => {});
    console.error('\n✗ Migration failed — rolled back:', err.message);
    console.error(err.stack);
    process.exit(1);
  } finally {
    pgClient.release();
    await pgPool.end();
  }
}

run();
