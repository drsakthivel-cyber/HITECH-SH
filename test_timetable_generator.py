import io
import json
import os
import tempfile
import unittest

import openpyxl


class TimetableGeneratorTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmpdir = tempfile.TemporaryDirectory()
        os.environ["USE_LOCAL_SQLITE"] = "1"
        os.environ["SQLITE_DB_PATH"] = os.path.join(cls._tmpdir.name, "test_tt.db")
        import server
        server.init_db()
        cls.server = server
        cls.app = server.app
        cls.app.config["TESTING"] = True

    @classmethod
    def tearDownClass(cls):
        try:
            if cls.server._sqlite_conn is not None:
                cls.server._sqlite_conn.close()
                cls.server._sqlite_conn = None
        except Exception:
            pass
        cls._tmpdir.cleanup()

    def setUp(self):
        self.client = self.app.test_client()
        # Reset key tables before each test
        for k in (
            "timetable.json",
            "timetable_generator.json",
            "timetable_terms.json",
            "staff.json",
            "subject_groups.json",
            "config.json",
        ):
            self.server.db_delete(k)
        # Log in as admin
        with self.client.session_transaction() as sess:
            sess["user"] = "admin"
            sess["role"] = "admin"
            sess["name"] = "Administrator"

    def _seed_existing_sem1(self):
        res = self.client.post(
            "/api/timetable/slot",
            json={
                "section": "CSE-A",
                "day": "Monday",
                "period": "1",
                "subject_code": "26MA101",
                "subject_name": "Sem 1 Maths",
                "staff_name": "Existing Sem1 Staff",
                "room": "103",
                "slot_type": "Theory",
            },
        )
        self.assertEqual(res.status_code, 200)

    def test_01_full_semester2_generation_and_constraints(self):
        self._seed_existing_sem1()

        # Verify /api/timetable returns generalized fields
        r_tt = self.client.get("/api/timetable")
        self.assertEqual(r_tt.status_code, 200)
        tt_init = r_tt.get_json()
        self.assertIn("college_name", tt_init)
        self.assertIn("academic_year", tt_init)
        self.assertIn("semester", tt_init)
        self.assertIn("departments", tt_init)

        # Build generalized Semester 2 config for 4 sections (42 hours each = 168 total slots)
        sections_cfg = [
            {"section": "CSE-A", "department": "CSE", "semester": "II Semester", "room": "103", "advisor1": "Dr. A. One", "advisor2": "Ms. B. Two", "enabled": True},
            {"section": "CSE-B", "department": "CSE", "semester": "II Semester", "room": "104", "advisor1": "Dr. C. Three", "advisor2": "Ms. D. Four", "enabled": True},
            {"section": "ECE-A", "department": "ECE", "semester": "II Semester", "room": "G04", "advisor1": "Dr. E. Five", "advisor2": "Ms. F. Six", "enabled": True},
            {"section": "ECE-B", "department": "ECE", "semester": "II Semester", "room": "G05", "advisor1": "Dr. G. Seven", "advisor2": "Ms. H. Eight", "enabled": True},
        ]

        allocations = [
            # Shared S&H Mathematics across CSE (4 + 1T = 5 hrs each -> 10 hrs for Mr. Arivumani)
            {"section": "CSE-A, CSE-B", "department": "S&H", "semester": "II Semester", "subject_code": "26MA201", "subject_name": "Vector Calculus & PDE", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Mr. S. Arivumani", "staff_dept": "S&H"},
            {"section": "CSE-A, CSE-B", "department": "S&H", "semester": "II Semester", "subject_code": "26MA201(T)", "subject_name": "Vector Calculus Tutorial", "slot_type": "Tutorial", "weekly_hours": 1, "block_pattern": "auto", "staff_name": "Mr. S. Arivumani", "staff_dept": "S&H"},
            # ECE Mathematics (10 hrs for Ms. M. Manimegalai)
            {"section": "ECE-A, ECE-B", "department": "S&H", "semester": "II Semester", "subject_code": "26MA202", "subject_name": "Complex Variables & Transforms", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Ms. M. Manimegalai", "staff_dept": "S&H"},
            {"section": "ECE-A, ECE-B", "department": "S&H", "semester": "II Semester", "subject_code": "26MA202(T)", "subject_name": "Complex Variables Tutorial", "slot_type": "Tutorial", "weekly_hours": 1, "block_pattern": "auto", "staff_name": "Ms. M. Manimegalai", "staff_dept": "S&H"},
            # English for ALL 4 sections (4 hrs * 4 = 16 hrs -> split between 2 staff)
            {"section": "CSE-A, CSE-B", "department": "S&H", "semester": "II Semester", "subject_code": "26EN201", "subject_name": "Technical Communication", "slot_type": "Theory", "weekly_hours": 3, "block_pattern": "auto", "staff_name": "Dr. D. Pradeek", "staff_dept": "S&H"},
            {"section": "ECE-A, ECE-B", "department": "S&H", "semester": "II Semester", "subject_code": "26EN201", "subject_name": "Technical Communication", "slot_type": "Theory", "weekly_hours": 3, "block_pattern": "auto", "staff_name": "Dr. A. Nafila", "staff_dept": "S&H"},
            # Physics Theory & Combined Lab (shared Physics Lab room, cap=1)
            {"section": "ALL", "department": "S&H", "semester": "II Semester", "subject_code": "26PH201", "subject_name": "Semiconductor & Optical Physics", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Dr. T. Anupriyanka", "staff_dept": "S&H"},
            {"section": "ALL", "department": "S&H", "semester": "II Semester", "subject_code": "26PH201L", "subject_name": "Physics & Materials Lab", "slot_type": "Practical", "weekly_hours": 3, "block_pattern": "3", "staff_name": "Dr. T. Anupriyanka", "staff_dept": "S&H", "staff2_name": "Ms. J. Shoba", "staff2_dept": "S&H", "room": "Physics Lab", "room_capacity": 1},
            # CSE Core (DEPT expansion!)
            {"section": "DEPT", "department": "CSE", "semester": "II Semester", "subject_code": "26CS201", "subject_name": "Python & Data Structures", "slot_type": "Theory", "weekly_hours": 5, "block_pattern": "auto", "staff_name": "Mrs. Ramalakshmi.B", "staff_dept": "CSE"},
            {"section": "DEPT", "department": "CSE", "semester": "II Semester", "subject_code": "26CS201L", "subject_name": "Python & DS Lab", "slot_type": "Practical", "weekly_hours": 4, "block_pattern": "2+2", "staff_name": "Mrs. Ramalakshmi.B", "staff_dept": "CSE", "staff2_name": "Mr. Murugan", "staff2_dept": "CSE", "room": "CSE Lab 1", "room_capacity": 1},
            {"section": "DEPT", "department": "CSE", "semester": "II Semester", "subject_code": "26CS202", "subject_name": "Digital Logic Design", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Ms. K. Priya", "staff_dept": "CSE"},
            {"section": "DEPT", "department": "CSE", "semester": "II Semester", "subject_code": "26CS203", "subject_name": "Computer Organization", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Mr. R. Karthik", "staff_dept": "CSE"},
            {"section": "DEPT", "department": "CSE", "semester": "II Semester", "subject_code": "26CS204", "subject_name": "Software Engineering Basics", "slot_type": "Theory", "weekly_hours": 3, "block_pattern": "auto", "staff_name": "Mr. Murugan", "staff_dept": "CSE"},
            {"section": "DEPT", "department": "CSE", "semester": "II Semester", "subject_code": "26TP702", "subject_name": "Softskills & Aptitude II", "slot_type": "Practical", "weekly_hours": 2, "block_pattern": "2", "staff_name": "Mr. Vignesh K", "staff_dept": "S&H"},
            # ECE Core (DEPT expansion!)
            {"section": "DEPT", "department": "ECE", "semester": "II Semester", "subject_code": "26EC201", "subject_name": "Electronic Devices & Circuits", "slot_type": "Theory", "weekly_hours": 5, "block_pattern": "auto", "staff_name": "Ms. N. Saranya", "staff_dept": "ECE"},
            {"section": "DEPT", "department": "ECE", "semester": "II Semester", "subject_code": "26EC201L", "subject_name": "Electronic Devices Lab", "slot_type": "Practical", "weekly_hours": 4, "block_pattern": "2+2", "staff_name": "Ms. N. Saranya", "staff_dept": "ECE", "staff2_name": "Ms. S. Brindha", "staff2_dept": "ECE", "room": "ECE Lab 1", "room_capacity": 1},
            {"section": "DEPT", "department": "ECE", "semester": "II Semester", "subject_code": "26EC202", "subject_name": "Circuit Analysis", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Ms. S. Brindha", "staff_dept": "ECE"},
            {"section": "DEPT", "department": "ECE", "semester": "II Semester", "subject_code": "26EC203", "subject_name": "Signals & Systems", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Dr. V. Rajesh", "staff_dept": "ECE"},
            {"section": "DEPT", "department": "ECE", "semester": "II Semester", "subject_code": "26CS205", "subject_name": "Programming in Python", "slot_type": "Theory", "weekly_hours": 3, "block_pattern": "auto", "staff_name": "Dr. P. Lalitha", "staff_dept": "CSE"},
            {"section": "DEPT", "department": "ECE", "semester": "II Semester", "subject_code": "26TP702", "subject_name": "Softskills & Aptitude II", "slot_type": "Practical", "weekly_hours": 2, "block_pattern": "2", "staff_name": "Mr. Rajasekar", "staff_dept": "S&H"},
            # Common General hours for ALL sections (5 hrs each -> total 42 hrs!)
            {"section": "ALL", "department": "S&H", "semester": "II Semester", "subject_code": "26MC802", "subject_name": "Tamils and Technology", "slot_type": "Theory", "weekly_hours": 2, "block_pattern": "auto", "staff_name": "Mrs. S. Senthilnayaki", "staff_dept": "S&H"},
            {"section": "ALL", "department": "S&H", "semester": "II Semester", "subject_code": "LIB", "subject_name": "Library", "slot_type": "General", "weekly_hours": 1, "block_pattern": "auto", "staff_name": "Dr. D. Pradeek", "staff_dept": "S&H"},
            {"section": "ALL", "department": "S&H", "semester": "II Semester", "subject_code": "TWM", "subject_name": "Tutor Ward Meeting", "slot_type": "General", "weekly_hours": 1, "block_pattern": "auto", "staff_name": "Mr. S. Arivumani", "staff_dept": "S&H"},
            {"section": "CSE-A", "department": "S&H", "semester": "II Semester", "subject_code": "SPORTS", "subject_name": "Sports", "slot_type": "General", "weekly_hours": 1, "block_pattern": "auto", "staff_name": "Mr. K. Kannan", "staff_dept": "S&H", "room": "Ground", "room_capacity": 4, "fixed_slots": "Sat-7"},
            {"section": "CSE-B, ECE-A, ECE-B", "department": "S&H", "semester": "II Semester", "subject_code": "SPORTS", "subject_name": "Sports", "slot_type": "General", "weekly_hours": 1, "block_pattern": "auto", "staff_name": "Mr. K. Kannan", "staff_dept": "S&H", "room": "Ground", "room_capacity": 4},
        ]

        payload = {
            "settings": {
                "academic_year": "2026-2027",
                "semester": "II Semester",
                "wef": "04.01.2027",
                "active_days": ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"],
                "sat_max_period": 7,
                "max_staff_hours_per_day": 5,
                "allow_lab_across_break": True,
                "archive_current": True,
                "sync_subject_groups": True,
            },
            "sections": sections_cfg,
            "allocations": allocations,
            "staff_constraints": [
                {"staff_name": "Mr. S. Arivumani", "max_per_day": 5, "unavailable": "Monday-1"}
            ],
            "seed": 42,
        }

        res = self.client.post("/api/timetable/generator/generate", json=payload)
        self.assertEqual(res.status_code, 200, res.get_json())
        data = res.get_json()
        self.assertTrue(data["ok"])
        self.assertEqual(data["unplaced"], [], f"Unplaced items: {data['unplaced']}")
        self.assertEqual(data["slots_placed"], 4 * 42)
        self.assertIn("archived_term", data)

        # Verify generated schedules in DB for zero clashes and exact rules
        tt = self.server.get_timetable()
        self.assertEqual(tt["term_meta"]["semester"], "II Semester")
        self.assertEqual(tt["term_meta"]["academic_year"], "2026-2027")

        staff_seen = {}  # (staff_id, day, pnum) -> sec
        room_seen = {}   # (room, day, pnum) -> count
        for s_cfg in sections_cfg:
            sec = s_cfg["section"]
            sec_sched = tt["schedules"][sec]
            sec_meta = tt["meta"][sec]
            self.assertEqual(sec_meta["department"], s_cfg["department"])
            self.assertEqual(sec_meta["semester"], "II Semester")

            # Fixed slot check on CSE-A and presence of SPORTS in all sections
            if sec == "CSE-A":
                sat7 = sec_sched["Saturday"]["7"]
                self.assertEqual(sat7["subject_code"], "SPORTS")
            sports_count = sum(1 for d in sec_sched.values() for sl in d.values() if sl["subject_code"] == "SPORTS")
            self.assertEqual(sports_count, 1)

            total_slots = 0
            for day, pmap in sec_sched.items():
                for pnum, slot in pmap.items():
                    total_slots += 1
                    for sid in (slot.get("staff_id"), slot.get("staff2_id")):
                        if sid:
                            key = (sid, day, pnum)
                            self.assertNotIn(key, staff_seen, f"Staff clash for {slot.get('staff_name')} on {day} P{pnum} between {staff_seen.get(key)} and {sec}")
                            staff_seen[key] = sec
                    rm = (slot.get("room") or "").strip().lower()
                    if rm in ("physics lab", "cse lab 1", "ece lab 1"):
                        rkey = (rm, day, pnum)
                        room_seen[rkey] = room_seen.get(rkey, 0) + 1
                        self.assertEqual(room_seen[rkey], 1, f"Lab clash in {rm} on {day} P{pnum}")
            self.assertEqual(total_slots, 42)

        # Check staff unavailable constraint (Mr. S. Arivumani must NOT be scheduled on Monday P1)
        staff_list = self.server.get_staff_list()
        ariv = next(s for s in staff_list if "arivumani" in s["name"].lower())
        self.assertEqual(ariv["department"], "S&H")
        self.assertNotIn((ariv["id"], "Monday", "1"), staff_seen)

        # Verify subject_groups synced
        groups = self.server.get_subject_groups()
        self.assertTrue(len(groups) >= 2)

        # Verify staff timetable endpoint & Excel export work
        r_st = self.client.get(f"/api/timetable/staff/{ariv['id']}")
        self.assertEqual(r_st.status_code, 200)
        self.assertEqual(r_st.get_json()["total_hours"], 14)

        r_exp = self.client.get("/api/timetable/export")
        self.assertEqual(r_exp.status_code, 200)
        wb_exp = openpyxl.load_workbook(io.BytesIO(r_exp.data))
        self.assertIn("CSE-A", wb_exp.sheetnames)

        # Verify snapshot restore brings back Sem 1 timetable
        terms = self.client.get("/api/timetable/terms").get_json()
        self.assertEqual(len(terms), 1)
        r_rest = self.client.post("/api/timetable/terms/load", json={"id": terms[0]["id"], "archive_current": True})
        self.assertEqual(r_rest.status_code, 200)
        tt_restored = self.server.get_timetable()
        self.assertEqual(tt_restored["schedules"]["CSE-A"]["Monday"]["1"]["subject_code"], "26MA101")

    def test_02_excel_template_and_import_roundtrip(self):
        r_save = self.client.post(
            "/api/timetable/generator/config",
            json={
                "settings": {"academic_year": "2026-2027", "semester": "II Semester", "wef": "05.01.2027"},
                "sections": [{"section": "IT-A", "department": "IT", "semester": "II Semester", "room": "G02", "advisor1": "Dr. X", "advisor2": "Ms. Y", "enabled": True}],
                "allocations": [{"section": "IT-A", "department": "IT", "semester": "II Semester", "subject_code": "26IT201", "subject_name": "Web Tech", "slot_type": "Theory", "weekly_hours": 4, "block_pattern": "auto", "staff_name": "Ms. K. Anitha", "staff_dept": "IT", "staff2_name": "", "staff2_dept": "", "room": "", "room_capacity": 1, "fixed_slots": ""}],
            },
        )
        self.assertEqual(r_save.status_code, 200)

        r_tpl = self.client.get("/api/timetable/generator/template?prefill=1")
        self.assertEqual(r_tpl.status_code, 200)
        wb = openpyxl.load_workbook(io.BytesIO(r_tpl.data))
        self.assertEqual(wb.sheetnames, ["Settings", "Sections", "Subjects_Faculty"])

        # Re-upload the exported workbook
        r_imp = self.client.post(
            "/api/timetable/generator/import-excel",
            data={"file": (io.BytesIO(r_tpl.data), "gen.xlsx")},
            content_type="multipart/form-data",
        )
        self.assertEqual(r_imp.status_code, 200)
        imp = r_imp.get_json()
        self.assertEqual(imp["allocations_count"], 1)
        self.assertEqual(imp["sections_count"], 1)
        self.assertEqual(imp["config"]["allocations"][0]["subject_code"], "26IT201")

    def test_03_overallocation_rejected_cleanly(self):
        res = self.client.post(
            "/api/timetable/generator/generate",
            json={
                "settings": {"active_days": ["Monday"], "sat_max_period": 7, "archive_current": False},
                "sections": [{"section": "AERO", "department": "AERO", "semester": "II Semester", "room": "G06", "enabled": True}],
                "allocations": [{"section": "AERO", "department": "AERO", "subject_code": "26AE201", "subject_name": "Aerodynamics", "slot_type": "Theory", "weekly_hours": 10, "staff_name": "Dr. Test"}],
            },
        )
        self.assertEqual(res.status_code, 400)
        self.assertIn("exceeding available 7 slots", res.get_json()["error"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
