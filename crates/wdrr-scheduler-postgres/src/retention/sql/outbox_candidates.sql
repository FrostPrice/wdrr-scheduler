SELECT published_at AS since, delivery_id AS id FROM scheduler_outbox
WHERE published_at IS NOT NULL AND body_scrubbed_at IS NULL
  AND published_at <= $1 - $2::bigint * interval '1 microsecond'
  AND (published_at,delivery_id) > (COALESCE($3::timestamptz,'-infinity'::timestamptz),COALESCE($4::text,''))
ORDER BY published_at,delivery_id LIMIT $5
