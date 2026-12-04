# HIT Attendance & Marks System — Complete Install Guide

Everything in this ZIP is the full, current system: attendance, CA marks,
end-semester analysis, student profiles (with photos and customizable
fields), a printable student biodata report with bulk PDF export, ID card
export, and an admin panel — all in one app, storing data in PostgreSQL.

Follow this from top to bottom on a fresh Windows PC. It doesn't assume
anything is already installed.

---

## What's in this ZIP

```
hit3/
├── server.py              ← the entire application
├── requirements.txt       ← Python packages it needs
├── start_windows.bat      ← double-click this to run it
├── start.sh                ← (Mac/Linux equivalent, not needed on Windows)
└── public/
    ├── login.html
    ├── index.html          ← the main dashboard
    ├── endsem.html         ← End Semester Analysis
    ├── studentprofile.html ← Student Profiles
    └── studentbiodata.html ← Student Biodata Report (single + bulk PDF)
```

---

## Step 1 — Install Python

1. Go to https://www.python.org/downloads/
2. Download the latest Python 3 installer for Windows
3. Run it. **Important:** on the first screen, check the box that says
   **"Add Python to PATH"** before clicking Install
4. Once installed, open Command Prompt and check it worked:
   ```
   python --version
   ```
   Should print something like `Python 3.12.x`

---

## Step 2 — Install PostgreSQL (the database)

1. Go to https://www.postgresql.org/download/windows/
2. Download and run the installer
3. Click through the installer with default options, **except**: when it
   asks for a password for the `postgres` superuser, set one and **write it
   down** — you'll need it in a moment
4. Leave the port as `5432` (default)
5. When it offers to launch "Stack Builder" at the end, you can skip/cancel that

Postgres now runs automatically as a Windows background service — it starts
on its own every time the PC boots, no action needed from you there.

## Step 3 — Create the database

1. Open the Start Menu → search **pgAdmin 4** → open it
2. It'll ask for the `postgres` password from Step 2 — enter it
3. In the left sidebar, right-click **Databases** → **Create → Database...**
4. Name it `hit_attendance` → click **Save**

*(If you prefer typing commands: open Command Prompt, run `psql -U postgres`,
enter the password, then type `CREATE DATABASE hit_attendance;` followed by `\q`.)*

---

## Step 4 — Set up this project

1. Unzip this ZIP somewhere permanent, e.g. `C:\hit3\`
2. Open Command Prompt, navigate into that folder:
   ```
   cd C:\hit3
   ```
3. Install the Python packages this app needs:
   ```
   pip install -r requirements.txt
   ```
   This takes a minute or two the first time.

---

## Step 5 — Tell the app how to reach the database

The app needs one piece of information: the database connection string. Set
it as a permanent environment variable so you don't have to type it every time.

1. Windows Start Menu → search **"environment variables"** → **"Edit the
   system environment variables"**
2. Click **"Environment Variables..."**
3. Under **"User variables"**, click **"New..."**
4. Fill in:
   - **Variable name:** `DATABASE_URL`
   - **Variable value:** `postgresql://postgres:YOUR_PASSWORD@localhost:5432/hit_attendance`

     Replace `YOUR_PASSWORD` with the actual password you set in Step 2. If
     your password contains `@`, `:`, `/`, or other special characters,
     those need to be URL-encoded (e.g. `@` becomes `%40`) — if you're
     unsure, it's simplest to pick a password using only letters and numbers.
5. Click OK through all the dialogs
6. **Close any open Command Prompt windows** and open a new one (required —
   it won't see the new variable otherwise)

---

## Step 6 — Start the app

Double-click **`start_windows.bat`** in the project folder.

You should see:
```
Database ready (kv_store, blob_store tables OK).
======================================================
  HIT Attendance and Marks System - Starting...
======================================================
  Open browser and go to: http://localhost:5000
  Admin login : admin / admin123
  Staff login : staff1 / staff123
======================================================
```

Open **http://localhost:5000** in your browser.

**Log in with `admin` / `admin123`, then change the password immediately**
(Admin Panel → Change Password) — these are public default credentials.

---

## Step 7 — Keep it running automatically (optional but recommended)

The steps above work, but require someone to double-click the `.bat` file
every time the PC restarts. For a real department deployment, you want this
running as a background service that starts on its own.

**Recommended: NSSM** (Non-Sucking Service Manager) — turns the app into a
proper Windows service.

1. Download NSSM from https://nssm.cc/download, extract it
2. Open Command Prompt **as Administrator**, navigate to where you extracted it
3. Run:
   ```
   nssm install HIT
   ```
4. In the GUI that opens:
   - **Path:** point it to your Python executable (find it with `where python`)
   - **Startup directory:** `C:\hit3` (or wherever you unzipped this)
   - **Arguments:** `server.py`
5. Go to the **Environment** tab, add:
   ```
   DATABASE_URL=postgresql://postgres:YOUR_PASSWORD@localhost:5432/hit_attendance
   ```
   (Services don't always inherit the environment variable from Step 5 the
   same way your user login does — setting it directly on the service here
   is more reliable.)
6. Click **Install service**
7. Start it: `nssm start HIT`

Now the app starts automatically every time Windows boots, no one needs to
touch anything.

---

## Using the app day-to-day

The sidebar has every module:
- **Dashboard** — daily attendance overview
- **Students** — roster management, bulk Excel upload
- **Mark Attendance** — FN/AN sessions
- **Reports** — printable attendance reports
- **CA Marks** — internal assessment marks
- **End Semester Analysis** — upload university result PDFs, get pass %,
  toppers, arrears, and a CA-vs-final comparison
- **Student Profiles** — extended personal details (Aadhaar, DOB, contacts,
  parents, address, photo), fully customizable fields, bulk Excel import,
  ID card export
- **Student Profile Report** — type a register number, get a printable
  one-page A4 biodata with photo and attendance summary; or bulk-download
  a PDF of an entire section/branch at once
- **Settings** / **Admin Panel** — academic year, staff logins, backup

---

## Backing up your data

Admin Panel → **Download Backup** — one click gets you a ZIP of everything
(students, attendance, marks, profiles, photos) as it currently stands in
the database. Good practice: do this occasionally and keep a copy somewhere
separate (USB drive, network share) as extra insurance.

---

## If something goes wrong

- **"DATABASE_URL is not set" error when starting:** you skipped or
  mistyped Step 5, or opened Command Prompt before setting it — close and
  reopen Command Prompt, or just double-click `start_windows.bat` fresh
  after finishing Step 5.
- **Page loads but login fails:** double check you used `admin` / `admin123`
  exactly (case matters on the password).
- **"Could not reach the server" in the browser:** the app isn't running —
  check the Command Prompt window for `start_windows.bat` is still open and
  didn't show an error.
- **Anything else:** copy the exact error text from the Command Prompt
  window — that's almost always enough to diagnose immediately.
