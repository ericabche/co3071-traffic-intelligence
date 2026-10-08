# Storage & replication — Person 3

Database schema and the sink implementation that workers write
processed events into. RDS Postgres with a read replica or Multi-AZ.

The events table needs a UNIQUE constraint on `event_id`; that is
what turns at-least-once delivery into an exactly-once effect.
See `app/worker/sink.py` for the interface to implement.