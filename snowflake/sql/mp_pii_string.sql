CASE
  -- Only the primary role counts: secondary roles must never unmask data.
  WHEN CURRENT_ROLE() IN (${raw_roles}) THEN val
  WHEN CURRENT_ROLE() = 'SUPPORT' THEN
    CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('${tag}')
      WHEN 'NAME'  THEN LEFT(val, 1) || '***'
      WHEN 'EMAIL' THEN '***@' || SPLIT_PART(val, '@', 2)
      WHEN 'PHONE' THEN '***' || RIGHT(REGEXP_REPLACE(val, '[^0-9]', ''), 4)
      WHEN 'IP'    THEN SPLIT_PART(val, '.', 1) || '.' || SPLIT_PART(val, '.', 2) || '.x.x'
      WHEN 'CARD'  THEN val
      ELSE '***'
    END
  WHEN CURRENT_ROLE() = 'MARKETING' THEN
    CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('${tag}')
      WHEN 'NAME'    THEN REGEXP_REPLACE(val, '(.).', '\\1*')
      WHEN 'EMAIL'   THEN LEFT(SHA2(LOWER(SPLIT_PART(val, '@', 1))), 8) || '@' || SPLIT_PART(val, '@', 2)
      WHEN 'PHONE'   THEN CASE WHEN val IS NULL THEN NULL WHEN LEFT(val, 1) = '+' THEN LEFT(val, 3) || '***' ELSE '***' END
      WHEN 'ADDRESS' THEN LEFT(SHA2(LOWER(val)), 12)
      WHEN 'IP'      THEN SPLIT_PART(val, '.', 1) || '.' || SPLIT_PART(val, '.', 2) || '.0.0'
      WHEN 'CARD'    THEN REPEAT('*', LENGTH(val))
      ELSE '***'
    END
  ELSE '***'
END
