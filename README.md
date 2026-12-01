# NFInventoryManager

A desktop tool, built for a No Frills grocery store, that automates a daily inventory check. The owner
used to do this by hand in Excel: export each department's inventory, find the items at zero or very
low stock, remove the items on the store's do-not-order (DNO) list, and type the remaining article
numbers into SAP one at a time.

This tool does those steps in a Tkinter GUI. It filters the inventory exports with pandas, keeps the DNO
list and daily inventory history in a shared PostgreSQL database, and enters the resulting article
numbers into the SAP GUI through scripted mouse and keyboard input.

## Features

- **Inventory import.** Load one or more department Excel exports (`.xlsx`). Files are merged and
  de-duplicated by article number. Indicator lights show which departments have been loaded. Selected
  merchandise categories (for example, some produce and periodicals) are filtered out by a configurable
  prefix list.
- **Zero-stock finder.** Finds articles with inventory ≤ 0 that are not on the DNO list.
- **Low-stock finder.** Finds articles with 0 < inventory ≤ `LOW_THRESHOLD` (default 2).
- **SAP entry automation.** Sends the zero or low article list to the SAP entry screen with
  PyAutoGUI, using fixed screen coordinates. The confirmation dialog shows an estimated duration.
- **DNO management.** Add an article to the PostgreSQL `dno` table or deactivate one.
  `dno_to_server.py` migrates an older local SQLite `dno.db` into PostgreSQL.
- **Inventory history.** Uploads each day's counts to PostgreSQL. New articles are added to `products`,
  and the day's count is upserted into a weekly `dailycheckin` row. Upload runs in a background thread
  with a progress bar, and happens automatically on exit if it was not done manually.
- **Product history chart.** Plots an article's daily inventory across a chosen range of ISO weeks
  (Matplotlib embedded in Tkinter).

## Project structure

```
NFInventoryManager/
├── server_integrated.py      # Main application (GUI, filtering, SAP automation, DB pipeline)
├── dno_to_server.py          # One-off migration: SQLite dno.db -> PostgreSQL dno table
├── Database Structure.txt    # PostgreSQL DDL for products and dailycheckin, plus an example query
└── set_up_tools/
    ├── findcord.py           # Prints mouse-click coordinates to calibrate SAP entry position
    └── set_up.txt            # Setup checklist
```

## Requirements

- A desktop session with the SAP GUI client open (the automation types into the SAP window)
- Python 3.12 (the version used in development)
- A PostgreSQL database reachable from the workstation

```bash
pip install pandas openpyxl psycopg2-binary pyautogui pynput matplotlib
```

## Setup

1. **Database.** Create the `products` and `dailycheckin` tables using `Database Structure.txt`. The
   `dno` table (`article VARCHAR(25) PRIMARY KEY, active BOOLEAN`) is created by `dno_to_server.py`, or
   can be created by hand.
2. **Connection settings.** Create a `config.json` next to the scripts. Keep it out of version control.
   ```json
   {
     "host": "<db-host>",
     "dbname": "<db-name>",
     "user": "<db-user>",
     "password": "<db-password>",
     "port": 5432
   }
   ```
3. **Screen coordinates.** Run `python set_up_tools/findcord.py`, click the SAP article-entry field, and
   copy the printed coordinates into `entryx` / `entryy` in `send_to_SAP()` in `server_integrated.py`.
4. **Store settings.** Department groupings, excluded categories and `LOW_THRESHOLD` are set in
   `FiltererApp.__init__`.

## Usage

```bash
python server_integrated.py
```

1. **Upload Excel** for each department export. The file needs these columns: `Department`,
   `Merchandise Category`, `Article Description`, `Article`, `Inventory`.
2. **Find Zeros** and/or **Find Lows**.
3. Put the SAP window in the calibrated position, then click **Send N 0's to SAP** or
   **Send N Lows to SAP**.
4. Optionally click **Send Inventory to Server** to record the day's counts, or **View Product History**
   to see an article's trend.

## Notes

- The DNO filter is applied to the zero-stock list only. The low-stock list does not check it.
- SAP input works by simulating mouse and keyboard input, not through an SAP API. It depends on the
  window position and screen resolution.
- The repository contains no measurements of time saved or other usage results.
