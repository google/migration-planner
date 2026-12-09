# Integration tests

These tests run the Migration Planner end to end against a real Microsoft 365
tenant and check that nothing breaks: the scan completes, and the report and
batch files are written. For Exchange and Files they also check that the
counts in the report equal known values, for a test mailbox and sites that do
not change. They do not check ETAs; the unit tests in `tests/` cover those
calculations.

Unlike the rest of `tests/`, they call Microsoft, so they need credentials for a
test tenant. Without credentials they fail straight away, before any network
call.

| Module | What it runs | Calls Microsoft |
| --- | --- | --- |
| `exchange_test` | Exchange Online planner | Yes |
| `chat_test` | Teams and Chat planner: a deep scan at 100% sampling, and a "Last 6 Months" scan | Yes |
| `files_test` | Files planner on a SharePoint site and a OneDrive user, in deep scan and shallow scan | Yes |
| `redaction_test` | The placeholder replacement described under "What the tests print" | No |
| `ci_setup_test` | The CI setup script described under "Running in CI" | No |

## What each scan test checks

- The scan reports no error and reports completion.
- The planner's run log has no line that reports a problem: a line with the
  word error, exception, fatal, warning or failed, in any case. The planner
  only logs a failure for a single mailbox, site or team and still reports
  completion, so this is the only place such a failure shows. Counter labels
  such as `Failed: 0/1`, and notices that a request is being retried, do not
  count.
- The report CSV is written with the expected header and lists the scanned
  entries, each once.
- The batch CSVs are written with the right header.
- Every row of the report has a suggested batch, and the batch files list what
  was scanned.
- Exchange and Files: the report's values equal the expected ones. See
  "Expected values" below. The Chat scans are left out, because their numbers
  can change without the test user changing.
- Shallow scan only: the certificate is accepted and no library failed.

## Running

The tests run in CI, before a pull request is merged. They are not meant to be
run on a developer's machine. A run needs:

- **Credentials** for the test tenant, in `M365_TENANT_ID`, `M365_CLIENT_ID`
  and `M365_CLIENT_SECRET`.
- **The input CSVs** in `tests/integration/inputs/`. See "What to scan" below.
- **A display.** The planners keep their scan flow in the window classes, so
  each scan creates a window object. A Linux machine without a desktop needs a
  virtual display (`xvfb`).
- **`tkinter`**, which ships with Python on Windows and macOS. On Debian or
  Ubuntu install `python3-tk`.

The command is:

```bash
python3 -m unittest tests.integration.exchange_test tests.integration.chat_test \
    tests.integration.files_test -v
```

Each scan runs in its own temporary folder, so the tests leave no `outputs/`,
`logs/` or `data/` in the repository. The temporary folders are deleted when
the run ends.

## What to scan

The tests never scan a whole tenant. Each scan is started the way a person
starts one with "Upload CSV": the test gives the planner a CSV file that names
one user (or one site). The planner gets the file unchanged.

The CSV files are read from the folder `tests/integration/inputs/`:

| File | Planner | Names |
| --- | --- | --- |
| `exchange_input.csv` | Exchange Online | One mailbox |
| `chat_input.csv` | Teams and Chat | One user |
| `files_sharepoint_input.csv` | Files | One SharePoint site |
| `files_onedrive_input.csv` | Files | One OneDrive user |

CI writes these files before the tests. They name the test tenant, so they are
not checked in. `example_inputs/` shows their format, with made-up values.

- A test fails when its file is missing from the folder.
- Each file names one small user (or site), so a scan takes about a minute.
- For Chat, choose a user who belongs to only a few teams. The deep scan reads
  every team the user is in.
- The Chat "Last 6 Months" scan is not limited by the CSV in the same way. It
  estimates from Microsoft's usage reports for the whole tenant, and it needs
  the `Reports.Read.All` permission.

## Expected values

The Exchange and Files tests compare the planner's report with values you
provide, in these files, also in `tests/integration/inputs/`:

| File | Compared with the report of |
| --- | --- |
| `exchange_expected.csv` | The Exchange scan |
| `files_sharepoint_deep_expected.csv`, `files_sharepoint_shallow_expected.csv` | The deep and the shallow scan of the SharePoint site |
| `files_onedrive_deep_expected.csv`, `files_onedrive_shallow_expected.csv` | The deep and the shallow scan of the OneDrive user |

To create one, run the planner itself once with the same input CSV and scan
mode, check the numbers in the report it writes under `outputs/`, and copy that
report. Keep the first column, which identifies the row, and the columns you
want compared; delete the others. `example_inputs/` has an example of each. In
CI the files are written from secrets, like the input CSVs.

- Every column in the file is compared, as text. A column you leave out is not.
- The report must have exactly the rows of the file.
- Use a mailbox, site and OneDrive that nobody else changes. One new email or
  file makes the test fail until the file is updated.
- A deep and a shallow scan have separate files, because their reports differ:
  a shallow scan has a `Failed DL Count` column and writes `N/A` where it does
  not count.

## What the tests print

CI logs of a public repository can be read by anyone. Before a test prints
anything the planner wrote, `redaction.py` replaces the client secret, tenant
ID, client ID, tenant name, user and site with placeholders such as `<TENANT>`,
`<USER>` and `<SITE>`, in every form it knows (for example the user's OneDrive
address). A failed test therefore still shows the planner's message:

```
[WARNING] User '<USER>' was not found in the tenant. Skipped.
```

Two variables exist for debugging the tests outside CI: `MP_IT_RAW_OUTPUT=1`
shows the output without placeholders, and `MP_IT_KEEP_FILES=1` keeps the
planner's reports and logs, which are otherwise deleted when the run ends.
Never set them in CI.

## Credentials

| Variable | Use |
| --- | --- |
| `M365_TENANT_ID`, `M365_CLIENT_ID`, `M365_CLIENT_SECRET` | Used by every test |
| `MP_IT_RAW_OUTPUT=1` | Print the planner's output as it is, without placeholders. Never set in CI. |
| `MP_IT_KEEP_FILES=1` | Keep the scan outputs and logs after the run. Never set in CI. |

The tests never print the credentials, unless `MP_IT_RAW_OUTPUT` is set. See
"What the tests print" above.

### Shallow scan

Shallow scan signs in with a certificate, not the client secret. The tests do
not upload one. They rely on a certificate that is already registered on the
app, and one certificate serves every run:

1. Run a shallow scan once. The planner creates `certificate.pem` and
   `passkey.pfx` under `certificate/<tenant>_<client>/`.
2. Upload `certificate.pem` to the app registration (Certificates & secrets >
   Certificates). This is done once, by hand.
3. Keep both files. `passkey.pfx` holds the private key, so store it as
   carefully as the client secret.

The `certificate/` folder is not checked in, so a clean checkout has no
certificate. CI writes the two files back under
`certificate/<tenant>_<client>/` before the tests. When the files are missing, the
shallow scan tests fail and say so; they never let the planner create a new,
unregistered certificate.

The certificate is valid for two years. `passkey.pfx` is encrypted with the
client secret, so rotating the client secret means creating and uploading a new
certificate as well.

The shallow scan tests run the planner's own certificate check first and fail
with its message if Microsoft does not accept the certificate.

## How the tests drive the planner

`planner_runner.py` creates the planner's window object, sets its variables in
code, and calls `execute_migration_scan()` directly. The dialogs in
`start_scan()` are skipped. The planner reports failures on a queue instead of
raising, so every scan test first checks that the queue holds no error.

`constants.py` holds the constants of all the tests: the names of the
environment variables and input files, and the names and columns of the files
each planner writes. Update it when the planner's output format changes.

The scans run one after another in the test process. There is no time limit on
a single scan; in CI the job's time limit stops a scan that hangs.

## Running in CI

These workflows in `.github/workflows/` run the tests:

- `integration-tests.yml` runs the live tests after each merge to `main`, every
  night, and when started by hand. It runs them on Windows, Linux and macOS,
  one after another. If they fail, it opens an issue, or adds a comment to the
  one already open.
- `integration-tests-pr.yml` runs the live tests on a pull request before it is
  merged, once a reviewer has approved the run, on the same three operating
  systems at the same time. It runs only for pull requests from branches
  inside this repository, not from forks.

The live tests read their credentials from the secrets of an environment:
`integration-tests`, which only the `main` branch may use, and for pull
requests `integration-tests-pr`, which requires a reviewer's approval for every
run. Both hold the same secrets:

| Secret | Holds |
| --- | --- |
| `M365_TENANT_ID`, `M365_CLIENT_ID`, `M365_CLIENT_SECRET` | The test app's credentials |
| `MP_IT_EXCHANGE_USER`, `MP_IT_CHAT_USER`, `MP_IT_ONEDRIVE_USER` | The email address of the user each planner scans |
| `MP_IT_SHAREPOINT_SITE` | The address of the site the Files planner scans |
| `MP_IT_CERTIFICATE_PEM_B64`, `MP_IT_PASSKEY_PFX_B64` | The two shallow scan certificate files, base64-encoded |
| `MP_IT_EXCHANGE_EXPECTED`, `MP_IT_SHAREPOINT_DEEP_EXPECTED`, `MP_IT_SHAREPOINT_SHALLOW_EXPECTED`, `MP_IT_ONEDRIVE_DEEP_EXPECTED`, `MP_IT_ONEDRIVE_SHALLOW_EXPECTED` | The text of each expected values file |

`ci_setup.py` writes the input CSV files and the certificate files from those
secrets before the tests: the CSVs into `tests/integration/inputs/`, and the
certificate into the planner's `certificate/` folder. The CI machine is
discarded when the job ends.
To encode a certificate file, run `base64 -w0 passkey.pfx` on Linux or
`base64 -i passkey.pfx` on macOS.

## Adding another tool

`harness.py` does not depend on the planner. It reads the credentials and the
input CSV files, gives each scan its own folder, and holds the checks. To cover
another tool, add a runner module for it next to `planner_runner.py`, and a
test module that calls it. `redaction.py` is shared as well.
