-- Already processed silent devices with active alarms must not occupy the due queue.
UPDATE device_state
SET offline_check_at = COALESCE((body->>'offlineRetryAt')::bigint, 0)
WHERE offline_check_at > 0 AND business_status = 'ALARM'
  AND body->>'dataStatus' = 'SILENT'
  AND (body->>'offlineAt')::bigint = last_seen_at +
      (COALESCE((body->>'reportIntervalSec')::bigint, 0) +
       COALESCE((body->>'offlineToleranceSec')::bigint, 0)) * 1000;
