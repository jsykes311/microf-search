"""Durable, single-instance queue. An interrupted request is never replayed."""

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager

from customer_comms import sendgrid_payload


class Queue:
    def __init__(self, path):
        self.path = path
        with self.tx() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS campaign (
                    id TEXT PRIMARY KEY, digest TEXT NOT NULL UNIQUE,
                    snapshot TEXT NOT NULL, state TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS message (
                    id TEXT PRIMARY KEY, campaign TEXT NOT NULL REFERENCES campaign(id),
                    row_no INTEGER NOT NULL, email TEXT NOT NULL, variant TEXT NOT NULL,
                    state TEXT NOT NULL, attempt TEXT, attempts INTEGER DEFAULT 0,
                    after INTEGER DEFAULT 0, UNIQUE(campaign, row_no)
                );
                CREATE TABLE IF NOT EXISTS audit (
                    id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, campaign TEXT NOT NULL,
                    actor TEXT NOT NULL, action TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS delivery_event (
                    id TEXT PRIMARY KEY, message TEXT NOT NULL REFERENCES message(id),
                    kind TEXT NOT NULL, occurred INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS delivery_message ON delivery_event(message);
                CREATE TABLE IF NOT EXISTS workspace (
                    owner TEXT PRIMARY KEY, revision INTEGER NOT NULL, data TEXT NOT NULL,
                    updated INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS internal_test (
                    campaign TEXT NOT NULL REFERENCES campaign(id), variant TEXT NOT NULL,
                    state TEXT NOT NULL, PRIMARY KEY(campaign,variant)
                );
                CREATE TABLE IF NOT EXISTS dispatch_control (
                    id INTEGER PRIMARY KEY CHECK(id=1), not_before INTEGER NOT NULL
                );
            """)
            if "updated" not in {r[1] for r in db.execute("PRAGMA table_info(workspace)")}:
                try:
                    db.execute("ALTER TABLE workspace ADD COLUMN updated INTEGER NOT NULL DEFAULT 0")
                except sqlite3.OperationalError as exc:
                    if "duplicate column name" not in str(exc):
                        raise

    @contextmanager
    def tx(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA secure_delete=ON")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def audit(db, campaign, actor, action):
        db.execute("INSERT INTO audit(ts,campaign,actor,action) VALUES (?,?,?,?)",
                   (int(time.time()), campaign, actor, action))

    def stage(self, snapshot, digest, actor):
        import hashlib
        if hashlib.sha256(snapshot.encode()).hexdigest() != digest:
            raise ValueError("Snapshot digest mismatch")
        data = json.loads(snapshot)
        campaign = uuid.uuid4().hex
        with self.tx() as db:
            db.execute("INSERT INTO campaign VALUES (?,?,?,?)",
                       (campaign, digest, snapshot, "review"))
            db.executemany(
                """INSERT INTO message(id,campaign,row_no,email,variant,state)
                   VALUES(?,?,?,?,?,'queued')""",
                [(uuid.uuid4().hex, campaign, r["row"], r["email"], r["privacy_type"])
                 for r in data["recipients"]],
            )
            self.audit(db, campaign, actor, "staged")
        return campaign

    def approve(self, campaign, digest, actor, *, confirmed):
        if confirmed is not True or not actor:
            raise ValueError("Explicit approval required")
        with self.tx() as db:
            change = db.execute("""UPDATE campaign SET state='approved'
                WHERE id=? AND digest=? AND state='review'""", (campaign, digest))
            if change.rowcount != 1:
                raise ValueError("Review snapshot changed or already approved")
            self.audit(db, campaign, actor, "approved")

    def pause(self, campaign, actor, *, resume=False, owned=False):
        old, new = ("paused", "approved") if resume else ("approved", "paused")
        with self.tx() as db:
            if owned:
                self.owned_campaign(db, campaign, actor)
            if resume and db.execute("""SELECT 1 FROM message WHERE campaign=?
                AND state IN ('sending','uncertain','rejected') LIMIT 1""", (campaign,)).fetchone():
                raise ValueError("Cannot resume while sends are in flight or outcomes need reconciliation")
            change = db.execute("UPDATE campaign SET state=? WHERE id=? AND state=?",
                                (new, campaign, old))
            if change.rowcount != 1:
                raise ValueError("Invalid campaign transition")
            self.audit(db, campaign, actor, "resumed" if resume else "paused")

    def recover_on_startup(self):
        """Call once, only after acquiring the exclusive worker lock."""
        with self.tx() as db:
            campaigns = db.execute("SELECT DISTINCT campaign FROM message WHERE state='sending'").fetchall()
            db.execute("UPDATE message SET state='uncertain' WHERE state='sending'")
            for row in campaigns:
                db.execute("UPDATE campaign SET state='paused' WHERE id=?", (row[0],))
                self.audit(db, row[0], "worker", "paused_after_interrupted_request")

    def claim(self):
        """Atomically reserve one bounded, single-variant batch."""
        now = int(time.time())
        with self.tx() as db:
            if db.execute("SELECT 1 FROM dispatch_control WHERE not_before>?", (now,)).fetchone():
                return None
            if db.execute("SELECT 1 FROM message WHERE state='sending' LIMIT 1").fetchone():
                return None
            first = db.execute("""SELECT m.campaign,m.variant,c.snapshot FROM message m
                JOIN campaign c ON c.id=m.campaign
                WHERE c.state='approved' AND m.state='queued' AND m.after<=?
                ORDER BY m.after,m.row_no LIMIT 1""", (now,)).fetchone()
            if first is None:
                return None
            rows = db.execute("""SELECT * FROM message WHERE campaign=? AND variant=?
                AND state='queued' AND after<=? ORDER BY row_no LIMIT 100""",
                (first["campaign"], first["variant"], now)).fetchall()
            recipients, seen = [], set()
            for row in rows:
                email = row["email"].casefold()
                if email not in seen:
                    recipients.append({"email": row["email"], "message_id": row["id"]})
                    seen.add(email)
                if len(recipients) == 50:
                    break
            data = json.loads(first["snapshot"])
            payload = sendgrid_payload(data["sender"], data["variants"][first["variant"]],
                                       recipients, sandbox=False)
            attempt = uuid.uuid4().hex
            db.executemany("""UPDATE message SET state='sending',attempt=?,attempts=attempts+1
                            WHERE id=? AND state='queued'""",
                           [(attempt, r["message_id"]) for r in recipients])
            return attempt, payload

    def finish(self, attempt, status, retry_after=0):
        """Only explicit 429 rejections may be retried; unknown outcomes are held."""
        with self.tx() as db:
            rows = db.execute("SELECT DISTINCT campaign FROM message WHERE attempt=? AND state='sending'",
                              (attempt,)).fetchall()
            if not rows:
                return
            campaign = rows[0][0]
            if status == 202:
                state = "accepted"
            elif status == 429:
                state = "rate_limited"
                deadline = int(time.time()) + min(900, max(30, retry_after))
                db.execute("""INSERT INTO dispatch_control VALUES(1,?)
                            ON CONFLICT(id) DO UPDATE SET not_before=max(not_before,excluded.not_before)""",
                           (deadline,))
                db.execute("""UPDATE message SET state='queued', after=?
                    WHERE attempt=? AND state='sending' AND attempts<4""",
                    (deadline, attempt))
            elif isinstance(status, int) and 400 <= status < 500:
                state = "rejected"
            else:
                state = "uncertain"
            db.execute("UPDATE message SET state=? WHERE attempt=? AND state='sending'",
                       (state, attempt))
            if state in {"uncertain", "rejected"}:
                db.execute("UPDATE campaign SET state='paused' WHERE id=?", (campaign,))
            elif not db.execute("""SELECT 1 FROM message WHERE campaign=? AND
                state IN ('queued','sending') LIMIT 1""", (campaign,)).fetchone():
                db.execute("UPDATE campaign SET state='finished' WHERE id=?", (campaign,))
            self.audit(db, campaign, "worker", "request_" + state)

    def counts(self, campaign):
        with self.tx() as db:
            return dict(db.execute("SELECT state,count(*) FROM message WHERE campaign=? GROUP BY state",
                                   (campaign,)).fetchall())

    def record_delivery(self, events):
        with self.tx() as db:
            db.executemany("""INSERT OR IGNORE INTO delivery_event
                SELECT ?,id,?,? FROM message WHERE id=? AND
                state IN ('sending','accepted','uncertain','closed_unknown')""", events)

    def delivery_report(self, campaign):
        with self.tx() as db:
            return [dict(row) for row in db.execute("""
                SELECT m.row_no,m.state AS submission,
                (SELECT kind FROM delivery_event WHERE message=m.id
                 ORDER BY occurred DESC,
                 CASE kind WHEN 'bounce' THEN 3 WHEN 'dropped' THEN 3
                 WHEN 'delivered' THEN 2 WHEN 'deferred' THEN 1 ELSE 0 END DESC,id DESC
                 LIMIT 1) AS delivery, m.id AS message_id
                FROM message m WHERE m.campaign=? ORDER BY row_no
            """, (campaign,))]

    def workspace(self, owner):
        with self.tx() as db:
            row = db.execute("SELECT revision,data FROM workspace WHERE owner=?", (owner,)).fetchone()
        return (row[0], json.loads(row[1])) if row else (0, {})

    def save_workspace(self, owner, revision, data):
        with self.tx() as db:
            db.execute("INSERT OR IGNORE INTO workspace(owner,revision,data) VALUES (?,0,'{}')", (owner,))
            changed = db.execute("UPDATE workspace SET revision=revision+1,data=?,updated=? WHERE owner=? AND revision=?",
                                 (json.dumps(data), int(time.time()), owner, revision))
            if not changed.rowcount:
                raise ValueError("Workspace changed in another tab. Reload before saving.")
        return revision + 1

    @staticmethod
    def owned_campaign(db, campaign, owner):
        row = db.execute("""SELECT c.* FROM campaign c JOIN audit a ON a.campaign=c.id
                            WHERE c.id=? AND a.actor=? AND a.action='staged'""",
                         (campaign, owner)).fetchone()
        if not row:
            raise LookupError("Campaign not found")
        return row

    def campaign_review(self, campaign, owner):
        with self.tx() as db:
            row = self.owned_campaign(db, campaign, owner)
            tests = dict(db.execute("SELECT variant,state FROM internal_test WHERE campaign=?",
                                    (campaign,)).fetchall())
            progress = dict(db.execute("SELECT state,count(*) FROM message WHERE campaign=? GROUP BY state",
                                      (campaign,)).fetchall())
            return dict(digest=row["digest"], state=row["state"], tests=tests, progress=progress,
                        **json.loads(row["snapshot"]))

    def reserve_test(self, campaign, owner, variant):
        with self.tx() as db:
            row = self.owned_campaign(db, campaign, owner)
            data = json.loads(row["snapshot"])
            if row["state"] != "review" or variant not in data["variants"]:
                raise ValueError("Test requires a staged content variant")
            result = db.execute("INSERT OR IGNORE INTO internal_test VALUES (?,?,'uncertain')",
                                (campaign, variant))
            if not result.rowcount:
                raise ValueError("Test already attempted; review its result before doing anything else.")
            self.audit(db, campaign, owner, "internal_test_reserved")
            return data["sender"], data["variants"][variant]

    def finish_test(self, campaign, variant, status):
        state = "accepted" if status == 202 else (
            "rejected" if isinstance(status, int) and 400 <= status < 500 else "uncertain")
        with self.tx() as db:
            db.execute("UPDATE internal_test SET state=? WHERE campaign=? AND variant=?",
                       (state, campaign, variant))
            self.audit(db, campaign, "system", "internal_test_" + state)
        return state

    def approve_reviewed(self, campaign, digest, owner, confirmed):
        if confirmed is not True:
            raise ValueError("Explicit approval required")
        with self.tx() as db:
            row = self.owned_campaign(db, campaign, owner)
            accepted = {r[0] for r in db.execute(
                "SELECT variant FROM internal_test WHERE campaign=? AND state='accepted'", (campaign,))}
            if row["digest"] != digest or row["state"] != "review":
                raise ValueError("Reviewed snapshot changed or already approved")
            if accepted != set(json.loads(row["snapshot"])["variants"]):
                raise ValueError("An accepted internal test is required for each variant")
            db.execute("UPDATE campaign SET state='approved' WHERE id=?", (campaign,))
            self.audit(db, campaign, owner, "approved")

    def reconcile_uncertain(self, campaign, owner, *, close_unverified=False, reference=""):
        """Never requeue. Use signed provider evidence or close as unknown/no resend."""
        import re
        if close_unverified and not re.fullmatch(r"[A-Z][A-Z0-9]{1,15}-[0-9]{1,12}", reference):
            raise ValueError("Use a case reference such as OPS-123 (no customer data)")
        with self.tx() as db:
            row = self.owned_campaign(db, campaign, owner)
            if row["state"] != "paused" or db.execute(
                    "SELECT 1 FROM message WHERE campaign=? AND state='sending'", (campaign,)).fetchone():
                raise ValueError("Reconciliation requires a paused campaign with no in-flight batch")
            evidenced = db.execute("""UPDATE message SET state='accepted'
                WHERE campaign=? AND state='uncertain' AND EXISTS
                (SELECT 1 FROM delivery_event WHERE message=message.id)""", (campaign,)).rowcount
            closed = 0
            if close_unverified:
                closed = db.execute("""UPDATE message SET state='closed_unknown'
                    WHERE campaign=? AND state='uncertain'""", (campaign,)).rowcount
            if evidenced:
                self.audit(db, campaign, owner, f"reconciled_signed_event:{evidenced}")
            if closed:
                self.audit(db, campaign, owner, f"closed_unknown_no_resend:{closed}:{reference}")
            if (evidenced or closed) and not db.execute("""SELECT 1 FROM message WHERE campaign=?
                AND state IN ('queued','sending','uncertain','rejected')""", (campaign,)).fetchone():
                db.execute("UPDATE campaign SET state='finished' WHERE id=?", (campaign,))
            return {"evidenced": evidenced, "closed_unknown": closed}

    def retention(self, *, workspace_days, campaign_days, apply=False, now=None):
        """Expire private inputs; retain digest, aggregate outcomes and audit tombstones."""
        if any(type(days) is not int or not 1 <= days <= 36500
               for days in (workspace_days, campaign_days)):
            raise ValueError("Specify approved retention periods, in whole days")
        now = int(time.time()) if now is None else now
        with self.tx() as db:
            workspaces = db.execute("""SELECT owner FROM workspace w
                WHERE updated>0 AND updated<=? AND data!='{}' AND NOT EXISTS (
                    SELECT 1 FROM audit a JOIN campaign c ON c.id=a.campaign
                    WHERE a.actor=w.owner AND a.action='staged' AND c.state IN ('approved','paused')
                )""", (now - workspace_days * 86400,)).fetchall()
            campaigns = db.execute("""SELECT c.id FROM campaign c
                WHERE c.state IN ('finished','review')
                AND (SELECT max(ts) FROM audit WHERE campaign=c.id)<=?
                AND NOT EXISTS (SELECT 1 FROM message m WHERE m.campaign=c.id
                    AND m.state IN ('sending','uncertain','rejected'))
                AND NOT EXISTS (SELECT 1 FROM internal_test t WHERE t.campaign=c.id AND t.state='uncertain')
                AND NOT EXISTS (SELECT 1 FROM delivery_event e JOIN message m ON m.id=e.message
                    WHERE m.campaign=c.id AND e.occurred>?)""",
                (now - campaign_days * 86400, now - campaign_days * 86400)).fetchall()
            if apply is True:
                db.executemany("UPDATE workspace SET data='{}',revision=revision+1,updated=0 WHERE owner=?",
                               workspaces)
                for (cid,) in campaigns:
                    counts = dict(db.execute("SELECT state,count(*) FROM message WHERE campaign=? GROUP BY state",
                                             (cid,)).fetchall())
                    delivery = dict(db.execute("""SELECT kind,count(*) FROM delivery_event
                        WHERE message IN (SELECT id FROM message WHERE campaign=?) GROUP BY kind""",
                                               (cid,)).fetchall())
                    db.execute("DELETE FROM delivery_event WHERE message IN (SELECT id FROM message WHERE campaign=?)", (cid,))
                    db.execute("DELETE FROM internal_test WHERE campaign=?", (cid,))
                    db.execute("DELETE FROM message WHERE campaign=?", (cid,))
                    archive = {"sender": "", "variants": {}, "recipients": [],
                               "archive": {"submission_counts": counts, "delivery_event_counts": delivery}}
                    db.execute("UPDATE campaign SET snapshot=?,state='archived' WHERE id=?",
                               (json.dumps(archive), cid))
                    self.audit(db, cid, "retention", "archived_customer_data")
            return {"workspaces": len(workspaces), "campaigns": len(campaigns), "applied": apply is True}
