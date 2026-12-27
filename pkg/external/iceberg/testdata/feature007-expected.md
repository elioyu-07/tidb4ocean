# Feature 007 fixture expectations

- The current schema keeps field IDs 1/2/3 even when `customer_id` is renamed by
  a later metadata view.
- Manifest entries may use partition spec 1 or 2 in the same snapshot.
- `event_time = 2026-01-02T12:00:00Z` projects to day `20455` for spec 1 and
  month `672` for spec 2; bucket projection is validated by the transform test
  vector rather than a display name.
- Missing file size/record count remains unknown and must not become zero.
