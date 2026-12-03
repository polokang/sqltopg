-- =============================================================================
-- 008_production_and_controller_alarms.sql
--
-- 2026-12-03：一次加两组列，外加一张统一视图。两件事无关，但改的是同一个
-- UPSERT 文件（src/upserts.js），分两次做要动两回、部署两回、验两回。
--
--   ① users.production                ← UserInfomation.Production        （10 §5.2 / §6.1）
--   ② controllers.send_sms_alarm      ← ControllerInfo.SendSMSAlarm      （09 §7.4，第 ④ 步）
--      controllers.send_email_alarm   ← ControllerInfo.SendEmailAlarm
--   ③ VIEW controller_alarm_subscriptions                                （09 §7.5）
--
-- ── ① 为什么要 production ───────────────────────────────────────────────────
--
-- BillingUser（付费主体）的定义是 `Production = 1 AND JWCode 非空`。PG 这边只有
-- jw_code，没有 production，于是 Pro / 巡检 / 报表都判不了谁是付费主体。
--
-- 现网这两者完全重合（JWCode 非空的 236 行全部 Production = 1，零例外），所以今天
-- 只看 jw_code **不会算错** —— 但那是巧合，不是约束。销售只填 JWCode 没勾
-- Production，判据就静默失真。
--
-- 🔴 **加了列不等于允许权限判定读它**（10 §4 的 M4）。它的用途只有三个：
--    展示、报表、10 §6.3 的巡检。老规则 `Production=1 → ['manager','owner']` 正是
--    把"付费"当成"管辖权"的反例 —— 它把 243 个 Owner 全变成了 Manager，
--    让同一 CompanyId 下的客户互相可见。
--
-- 🔴 **Owner 与本列无关。** Owner 是 per-controller 的关系，
--    `controllers.owner_user_id` 直接取 `ControllerInfo.AccManagerId`，
--    一条直接映射、没有派生。不要再把 Production 放回 Owner 的派生链。
--
-- ── ② 为什么要那两个告警列 ─────────────────────────────────────────────────
--
-- sqltopg 从来没同步过 ControllerInfo 的这两列，结果 Pro 连设备 Owner 的告警开关
-- 是开是关都显示不出来。注意区分两处同名列：
--
--   user_controller_assignments.send_*_alarm   被授权用户的开关  —— 早就在同步
--   controllers.send_*_alarm                   设备 Owner 的开关 —— 就是本次补的
--
-- ⚠️ 这两列在 Pro 里**只读**（2026-11-26 Hunter 定）：Pro 只写 UserInfomation 和
--    UserControllerAssignment 两张表，不写 ControllerInfo。改 Owner 的告警开关要去
--    老站或 adminpage。视图里 source='owner' 的行前端渲染成禁用。
--
-- ── ③ 视图不去重 ───────────────────────────────────────────────────────────
--
-- Owner 同时又有一行 UCA 时会出现两行（同一 unit_id + user_id，source 不同）。
-- 那是真实情况：两处各有开关、各自生效。在视图里合并会把"哪一处开着"抹掉，
-- 谁优先由调用方按业务决定。
--
-- ── 执行 ───────────────────────────────────────────────────────────────────
--
--   psql "$POSTGRESQL_URL" -v ON_ERROR_STOP=1 -f migrations/008_production_and_controller_alarms.sql
--
-- 🔴 **部署顺序：先跑本脚本，再部署新版 sqltopg。** 反过来的话新版的 UPSERT 引用
--    了还不存在的列，每轮同步直接报错回滚 —— 镜像会原地停住。
--
-- 幂等：ADD COLUMN IF NOT EXISTS + CREATE OR REPLACE VIEW，可重复执行。
--
-- ⚠️ **不要用 `npm run init-db` 代替本脚本。** 它的 DROP TABLE … CASCADE 会把
--    user_role_assignments 指向 users / companies 的三个外键静默删掉 —— 现在正在
--    ③ 的 7 天比对期里，那等于把验收手段砸了。真踩了就补跑
--    `aquareporter-api` 的 `npm run migrate -- 001`（它做"缺失即补"）。
--
-- 生效时间：三列都带 DEFAULT false，ALTER 本身不重写表、秒级完成。真实值由下一轮
--    同步（2 分钟内）填上 —— 新版 upserts.js 已经把它们加进了 IS DISTINCT FROM
--    元组，所以值不等的行会被判为"有变化"而写入。
--
-- 回滚：
--   DROP VIEW IF EXISTS controller_alarm_subscriptions;
--   ALTER TABLE controllers DROP COLUMN IF EXISTS send_email_alarm;
--   ALTER TABLE controllers DROP COLUMN IF EXISTS send_sms_alarm;
--   ALTER TABLE users       DROP COLUMN IF EXISTS production;
--   —— 回滚前先把 sqltopg 退回旧版，否则同步会因缺列而失败。
-- =============================================================================

BEGIN;

-- ① billingUser 判据的另一半。只用于展示 / 报表 / 巡检，权限判定不许读（M4）。
ALTER TABLE users
  ADD COLUMN IF NOT EXISTS production BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN users.production IS
  'UserInfomation.Production。billingUser = production AND jw_code 非空。仅展示/报表/巡检，权限判定不许读（10 §4 M4）';

-- ② 设备 Owner（owner_user_id ← AccManagerId）本人的告警开关。Pro 里只读。
ALTER TABLE controllers
  ADD COLUMN IF NOT EXISTS send_sms_alarm   BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS send_email_alarm BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN controllers.send_sms_alarm IS
  'ControllerInfo.SendSMSAlarm。设备 Owner 本人的开关，Pro 只读；被授权用户的开关在 user_controller_assignments';
COMMENT ON COLUMN controllers.send_email_alarm IS
  'ControllerInfo.SendEmailAlarm。同上';

-- ③ "这台设备上谁会收到告警" —— 两张表的开关对齐成一个形状，前端只写一套。
CREATE OR REPLACE VIEW controller_alarm_subscriptions AS
SELECT c.unit_id,
       c.owner_user_id AS user_id,
       'owner'::text   AS source,
       u.email,
       u.mobile,
       u.activated,
       c.send_email_alarm,
       c.send_sms_alarm
  FROM controllers c
  JOIN users       u ON u.user_id = c.owner_user_id
 WHERE c.owner_user_id IS NOT NULL
UNION ALL
SELECT a.unit_id,
       a.user_id,
       'assignment'::text,
       u.email,
       u.mobile,
       u.activated,
       a.send_email_alarm,
       a.send_sms_alarm
  FROM user_controller_assignments a
  JOIN users u ON u.user_id = a.user_id;

COMMIT;

-- 执行后自检：
--
--   -- 三列都在
--   SELECT table_name, column_name FROM information_schema.columns
--    WHERE (table_name = 'users'       AND column_name = 'production')
--       OR (table_name = 'controllers' AND column_name LIKE '%alarm%')
--    ORDER BY 1, 2;                          -- 期望 3 行
--
--   -- 等下一轮同步（≤2 分钟）跑完再查，这时才有真实值
--   SELECT count(*) FILTER (WHERE production)                AS billing_users,
--          count(*) FILTER (WHERE production AND jw_code IS NOT NULL) AS both,
--          count(*) FILTER (WHERE jw_code IS NOT NULL)       AS with_jw
--     FROM users;                            -- 三个数应当都是 236~237，重合
--
--   SELECT count(*) FILTER (WHERE send_sms_alarm)   AS sms,
--          count(*) FILTER (WHERE send_email_alarm) AS email
--     FROM controllers;                      -- 不应为 0；全 0 = 同步没把值带过来
--
--   -- 视图两条支路都出得来
--   SELECT source, count(*) FROM controller_alarm_subscriptions GROUP BY 1;
--
--   -- 比对期的闸还在（init-db 误跑会删掉外键）
--   SELECT count(*) FROM pg_constraint
--    WHERE conrelid = 'user_role_assignments'::regclass AND contype = 'f';  -- 期望 4
