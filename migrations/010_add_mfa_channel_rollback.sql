-- 010 回滚 · 删掉 users.mfa_channel
--
-- ⚠️ 跑之前先确认两件事，否则整轮同步会报错（四张表一个事务，整轮回滚）：
--
--   1. aquareporter-api 已经退回到不读 mfa_channel 的版本；
--   2. sqltopg 已经退回到旧镜像 —— 新镜像的 UPSERT_USERS 里有这个列名，
--      列一删就整轮失败。
--
-- 列里的值丢了不要紧：源头在 SQL Server，重新加列跑一轮同步就回来了。
--
-- ⚠️ 注意回滚**不会**把 mfa_enabled 的 toBool bug 修回去 —— 退回旧镜像后，
--    那 16 个邮件用户会重新被标成 false。这是旧行为，不是回滚引入的新问题。

BEGIN;

ALTER TABLE users DROP CONSTRAINT IF EXISTS users_mfa_channel_check;
ALTER TABLE users DROP COLUMN IF EXISTS mfa_channel;

COMMIT;
