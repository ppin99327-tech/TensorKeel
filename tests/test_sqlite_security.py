import contextlib
import hashlib,json,sqlite3,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from sqlite_security import connect_checked,SchemaRejected
from broker import Broker,Tenant,CPUBackend
from test_upgrade import hub,legacy
import disaster,upgrade

class SQLiteSecurity(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.d=Path(self.tmp.name)
        self.db=self.d/"ledger"
        hub(self.db).close()

    def tamper(self,sql):
        # Test fixture only: the real system never constructs these objects.
        with contextlib.closing(sqlite3.connect(self.db)) as c, c:
            c.executescript(sql)

    def test_runtime_hardening_and_refuse_extension_routes(self):
        c=connect_checked(self.db,"hub")
        try:
            self.assertEqual(c.execute("PRAGMA trusted_schema").fetchone(),(0,))
            if hasattr(c,"getconfig"):
                self.assertTrue(c.getconfig(sqlite3.SQLITE_DBCONFIG_DEFENSIVE))
            blocked=("ATTACH DATABASE ':memory:' AS other","CREATE VIRTUAL TABLE x USING fts5(word)",
                     "CREATE VIEW x AS SELECT * FROM jobs",
                     "CREATE TRIGGER x AFTER INSERT ON jobs BEGIN SELECT 1; END",
                     "PRAGMA writable_schema=ON","PRAGMA trusted_schema=ON",
                     "SELECT load_extension('not-a-library')")
            for sql in blocked:
                with self.subTest(sql=sql),self.assertRaises(sqlite3.DatabaseError):c.execute(sql)
            self.assertEqual(c.execute("SELECT count(*) FROM jobs").fetchone()[0],0)
        finally:c.close()

    def test_extra_schema_rejected_before_integrity_and_lock_reusable(self):
        for tag,sql in (
            ("view","CREATE VIEW sneaky AS SELECT id FROM jobs"),
            ("trigger","CREATE TRIGGER sneaky AFTER INSERT ON jobs BEGIN SELECT 1; END"),
            ("table","CREATE TABLE sneaky(word TEXT)"),
            ("index","CREATE INDEX sneaky ON jobs(tenant)"),
            ("alter","ALTER TABLE jobs ADD COLUMN sneaky TEXT"),
            ("fts","CREATE VIRTUAL TABLE sneaky USING fts5(word)"),
        ):
            with self.subTest(tag=tag):
                candidate=self.d/tag
                hub(candidate).close()
                with contextlib.closing(sqlite3.connect(candidate)) as c, c:c.execute(sql)
                for _ in range(2):
                    with self.assertRaises(SchemaRejected):hub(candidate)
                with self.assertRaises(SchemaRejected):disaster.inspect(candidate)
                with self.assertRaises(SchemaRejected):upgrade.stage(candidate,self.d/(tag+"-target"),True)
                self.assertFalse((self.d/(tag+"-target")).exists())

    def test_matching_archive_checksum_not_a_schema_authorization(self):
        arc=self.d/"backup"
        disaster.backup(self.db,arc)
        with contextlib.closing(sqlite3.connect(arc/"ledger.sqlite")) as c, c:
            c.execute("CREATE VIEW sneaky AS SELECT id FROM jobs")
        manifest=json.loads((arc/"manifest.json").read_text())
        manifest["database_sha256"]=hashlib.sha256((arc/"ledger.sqlite").read_bytes()).hexdigest()
        (arc/"manifest.json").write_text(json.dumps(manifest))
        with self.assertRaises(SchemaRejected):disaster.verify(arc)
        with self.assertRaises(SchemaRejected):disaster.restore(arc,self.d/"restore")
        self.assertFalse((self.d/"restore").exists())

    def test_changed_index_same_name_is_refused(self):
        self.tamper("DROP INDEX idx_jobs_queue; CREATE INDEX idx_jobs_queue ON jobs(id)")
        with self.assertRaises(SchemaRejected):hub(self.db)

    def test_existing_ledger_missing_table_fails_closed(self):
        self.tamper("DROP TABLE inventory")
        with self.assertRaises(SchemaRejected):hub(self.db)
        with contextlib.closing(sqlite3.connect(self.db)) as c, c:
            self.assertIsNone(c.execute("SELECT 1 FROM sqlite_schema WHERE name='inventory'").fetchone())

    def test_legitimate_missing_index_recreated(self):
        self.tamper("DROP INDEX idx_jobs_queue")
        h=hub(self.db)
        try:
            self.assertTrue(h.db.execute("SELECT 1 FROM sqlite_schema WHERE name='idx_jobs_queue'").fetchone())
        finally:h.close()

    def test_broker_refuses_hub_and_extra_catalog(self):
        def b(path):
            return Broker(str(path),{"t":Tenant(1,4,1000000,1000000,1000)},CPUBackend())
        with self.assertRaises(SchemaRejected):b(self.db)
        path=self.d/"broker";obj=b(path);obj.destroy()
        with contextlib.closing(sqlite3.connect(path)) as c, c:c.execute("CREATE VIEW x AS SELECT * FROM jobs")
        for _ in range(2):
            with self.assertRaises(SchemaRejected):b(path)

    def test_original_legacy_migration_allowed(self):
        old=self.d/"old";legacy(old)
        target=self.d/"target"
        plan=upgrade.stage(old,target,True)
        upgrade.transition(old,target,plan["upgrade_id"],"promote",True)
        hub(target).close()
