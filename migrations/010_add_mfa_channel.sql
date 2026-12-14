-- 010 · users 加 mfa_channel（R-146 登录二次验证的前置）
--
-- ════════════════════════════════════════════════════════════════════════════
-- 为什么要加这一列
-- ════════════════════════════════════════════════════════════════════════════
--
-- 老站 UserInfomation.RequiresTwoFactorAuth 是 tinyint：0=关 1=短信 2=邮件
-- （LoginController.cs:89 按这三个值分流，生产在跑）。
-- PG 这边只有一个 BOOLEAN 的 mfa_enabled，**渠道信息在同步时就丢了** ——
-- Pro 连"这个用户该收短信还是收邮件"都判断不了。
--
-- ⚠️ 而且丢的不只是渠道。旧代码写的是：
--
--        mfa_enabled: toBool(row.RequiresTwoFactorAuth)
--
--    toBool 是给 **BIT** 写的（`v === 1 || v === true || ...`），本列是 **tinyint**，
--    所以 **toBool(2) === false** —— 生产上 16 个"邮件 2FA"用户在 PG 里
--    全被标成「没开 2FA」。这一轮一并修掉：两列现在都由
--    derive.deriveMfaChannel() 派生，mfa_enabled = (mfa_channel <> 0)。
--
-- 生产现状（2026-12-14 查自 SQL Server）：
--
--     channel  users  active  phone_verified
--        0      5258   4525       3005
--        1        30     30         29        ← 短信，100% 活跃
--        2        16     14          7        ← 邮件，这 16 个正被错标成 false
--
-- ════════════════════════════════════════════════════════════════════════════
-- 执行顺序：这个脚本可以**先跑**，不用等镜像
-- ════════════════════════════════════════════════════════════════════════════
--
-- 与 009（删列）正好相反 —— **加列是向后兼容的**：
--
--   ① 先跑本脚本加列（DEFAULT 0，NOT NULL）
--      旧镜像的 UPSERT_USERS 里没有 mfa_channel，但有默认值，**同步照常跑不会报错**。
--      这期间 mfa_channel 全是 0，mfa_enabled 的 bug 还在，属于预期。
--
--   ② 再发 sqltopg 新镜像（derive.js / upserts.js / sync-simple.js / initDatabase.js /
--      migration-user.js 五处已改）。
--
--   ③ 等一轮同步（2 分钟），46 行自动回填。
--      **不需要手工 UPDATE** —— UPSERT 的 WHERE 元组里已经加进了 mfa_channel，
--      存量行会被判定为 IS DISTINCT FROM 从而触发更新。
--      （这正是容易漏的一步：只加进 DO UPDATE SET 而不加进 WHERE，
--        那 46 行因为其它列都没变会被整行跳过，永远填不上。）
--
--   ④ 最后才部署读这一列的 aquareporter-api。
--
-- 回滚：010_add_mfa_channel_rollback.sql。加列可逆，丢的只是渠道值，
--       重新跑一轮同步就回来了。

BEGIN;

ALTER TABLE users
  ADD COLUMN IF NOT EXISTS mfa_channel SMALLINT NOT NULL DEFAULT 0;

-- 0=关闭（含源库 NULL） 1=短信 2=邮件。越界值在 derive 侧已经收敛成 0，
-- 这里再加一道，免得将来有人绕过 derive 直接写库。
ALTER TABLE users
  DROP CONSTRAINT IF EXISTS users_mfa_channel_check;
ALTER TABLE users
  ADD CONSTRAINT users_mfa_channel_check CHECK (mfa_channel IN (0, 1, 2));

COMMENT ON COLUMN users.mfa_channel IS
  'UserInfomation.RequiresTwoFactorAuth：0=关 1=短信 2=邮件。老站 LoginController.cs:89 按此分流，双跑期不可改语义';
COMMENT ON COLUMN users.mfa_enabled IS
  'mfa_channel <> 0 的布尔投影。两列都由 sqltopg derive.deriveMfaChannel() 派生，不要用 toBool()';

COMMIT;

-- ════════════════════════════════════════════════════════════════════════════
-- 验证（跑完 ③ 之后执行，不是现在）
-- ════════════════════════════════════════════════════════════════════════════
--
-- 1) 渠道分布，应当与上面 SQL Server 那张表对得上：
--
--      SELECT mfa_channel,
--             COUNT(*)                                        AS users,
--             COUNT(*) FILTER (WHERE activated)               AS active_users,
--             COUNT(*) FILTER (WHERE mobile_verified)         AS phone_verified
--        FROM users
--       GROUP BY mfa_channel
--       ORDER BY mfa_channel;
--
--    ⚠️ 总数可能比 SQL Server 少几行 —— dedupeUsersByEmail 会丢掉重复邮箱的账号。
--       对不上先看同步日志里的「组重复邮箱已去重」那几行，再判断是不是真问题。
--       channel 1 / 2 这 46 行基数小，正常应当精确相等。
--
-- 2) 两列一致性，必须返回 0 行：
--
--      SELECT user_id, mfa_channel, mfa_enabled
--        FROM users
--       WHERE mfa_enabled <> (mfa_channel <> 0);
--
-- 3) 确认那 16 个邮件用户已经从 false 翻成 true：
--
--      SELECT COUNT(*) FROM users WHERE mfa_channel = 2 AND mfa_enabled;
--      -- 期望 16
--
-- 4) 同步本身没坏：
--
--      SELECT id, host, finished_at, status, rows_written, trigger_source
--        FROM sync_runs ORDER BY id DESC LIMIT 3;
--      -- 按 host（= 容器 id）对，别按时间猜（009 的教训）
