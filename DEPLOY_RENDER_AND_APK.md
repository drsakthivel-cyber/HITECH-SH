# Deploy to Render (PostgreSQL) & Build Android APK

This guide explains how to host **HIT Attendance & Marks System** on **Render** with **PostgreSQL** and install it on your Android phone as an **APK** (or PWA).

---

## Part 1 — Deploy to Render with PostgreSQL

1. **Push `hit3_FINAL_COMPLETE/` to GitHub**
   - Create a GitHub repository (private or public) and push the contents of `hit3_FINAL_COMPLETE/` so `server.py`, `requirements.txt`, `render.yaml`, and `public/` are at the repository root.

2. **Deploy via Render Blueprint (`render.yaml`)**
   - Go to [https://dashboard.render.com](https://dashboard.render.com) → **New +** → **Blueprint**.
   - Connect your GitHub repository.
   - Render will automatically read `render.yaml` and create:
     - A **Web Service** (`hit-attendance`) running `gunicorn server:app --bind 0.0.0.0:$PORT --workers 1 --threads 4`
     - A **PostgreSQL Database** (`hit-attendance-db`)
     - Environment variables `DATABASE_URL` (linked to the database) and `FLASK_SECRET` (auto-generated).
   - Click **Apply** and wait 2–3 minutes for the first build to finish.

3. **Open Your Live App**
   - Open your Render URL, e.g. `https://hit-attendance.onrender.com`.
   - Log in with `admin` / `admin123` and **change the default password immediately** in **Admin Panel → Change Password**.

> **Important (Free Tier Note):** Render's free PostgreSQL database expires after 30 days unless upgraded to a paid plan. Use **Admin Panel → Download Backup** regularly to save a ZIP copy of all data, or connect an external Postgres `DATABASE_URL` (such as Neon or Supabase).

---

## Part 2 — Install on Android Phone (APK or Instant App)

### Quick Option (No APK Needed — 10 Seconds)
1. Open `https://your-app.onrender.com` in **Google Chrome** on your Android phone.
2. Tap the **⋮ menu** → **Install app** (or **Add to Home screen**).
3. It installs on your home screen with the **HIT** icon and opens full-screen like a native app.

### Generate an Installable `.apk` File (via PWABuilder)
1. Once your app is live on Render (`https://your-app.onrender.com`), open [https://www.pwabuilder.com](https://www.pwabuilder.com) in your browser.
2. Paste your Render URL and click **Start**.
3. Click **Package for stores** → choose **Android** → **Generate Package**.
4. Download the generated ZIP — inside it you will find the signed **`.apk`** file (and `.aab` if you ever want Play Store).
5. Transfer the `.apk` to your Android phone and tap it to install (allow "Install from unknown sources" if prompted).
