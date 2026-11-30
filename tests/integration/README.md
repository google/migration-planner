# Integration tests

These tests run the Migration Planner end to end against a real Microsoft 365
tenant and check that nothing breaks: the scan completes, and the report and
batch files are written. They do not check the counts or ETAs the planner
reports; the unit tests in `tests/` cover those calculations.

Unlike the rest of `tests/`, they call Microsoft, so they need credentials for a
test tenant. Without credentials they fail straight away, before any network
call.

| Module | What it runs | Calls Microsoft |
| --- | --- | --- |
| `exchange_test` | Exchange Online planner | Yes |
| `chat_test` | Teams and Chat planner: a deep scan at 100% sampling, and a "Last 6 Months" scan | Yes |
| `files_test` | Files planner on a SharePoint site and a OneDrive user, in deep scan and shallow scan | Yes |
| `failure_handling_test` | Scans made to fail on purpose: a wrong client secret, and a shallow scan without a registered certificate | Yes |
| `redaction_test` | The placeholder replacement described under "What the tests print" | No |
| `ci_setup_test` | The CI setup script described under "Running in CI" | No |

## What each scan test checks

- The scan reports no error and reports completion, within its time limit.
- The planner's run log has no `[ERROR]` or `[WARNING]` line. The planner only
  logs a failure for a single mailbox, site or team and still reports
  completion, so this is the only place such a failure shows. Throttled
  requests that succeed on retry are logged without these tags.
- The report CSV is written with the expected header and lists the scanned
  entries, each once.
- The batch CSVs are written with the right header.
- Every row of the report has a suggested batch, and the batch files list what
  was scanned.
- Shallow scan only: the certificate is accepted and no library failed.

## Running

Run from the repository root:

```bash
pip install -r requirements.txt

export M365_TENANT_ID=...
export M365_CLIENT_ID=...
export M365_CLIENT_SECRET=...
export MP_IT_INPUT_DIR=/path/to/your/input/folder

python3 -m unittest tests.integration.exchange_test tests.integration.chat_test \
    tests.integration.files_test tests.integration.failure_handling_test -v
```

Requirements, beyond the planner's own:

- **A display.** The planners keep their scan flow in the window classes, so
  each scan creates a window object. On Windows and macOS the tests use your
  desktop. On Linux they use `xvfb-run` if it is installed, so nothing appears
  on screen; otherwise they use your display.
- **`tkinter`**, which ships with Python on Windows and macOS. On Debian or
  Ubuntu install `python3-tk`.

Each scan runs in its own process and its own temporary folder, so the tests
leave no `outputs/`, `logs/` or `data/` in the repository. The temporary folders
are deleted when the run ends. For a shallow scan the certificate files are
copied into `certificate/` and removed when the run ends.

## What to scan

The tests never scan a whole tenant. Each scan is started the way a person
starts one with "Upload CSV": the test gives the planner a CSV file that names
one user (or one site). The planner gets the file unchanged.

The CSV files are read from the folder named by `MP_IT_INPUT_DIR`:

| File | Planner | Names |
| --- | --- | --- |
| `exchange_input.csv` | Exchange Online | One mailbox |
| `chat_input.csv` | Teams and Chat | One user |
| `files_sharepoint_input.csv` | Files | One SharePoint site |
| `files_onedrive_input.csv` | Files | One OneDrive user |

Copy the `example_inputs/` folder to a place outside the repository, replace
the entries with ones from your test tenant, and point `MP_IT_INPUT_DIR` at
your copy. Do not check your copy in: it names your tenant.

- The tests that use a file are skipped when the file is missing from the
  folder, so a tenant that lacks a workload can still run the other tests.
- List one small user (or site) per file, so a scan takes about a minute. A
  scan is stopped after 20 minutes.
- For Chat, choose a user who belongs to only a few teams. The deep scan reads
  every team the user is in.
- The Chat "Last 6 Months" scan is not limited by the CSV in the same way. It
  estimates from Microsoft's usage reports for the whole tenant, and it needs
  the `Reports.Read.All` permission.

## What the tests print

CI logs of a public repository can be read by anyone. Before a test prints
anything the planner wrote, `redaction.py` replaces the client secret, tenant
ID, client ID, tenant name, user and site with placeholders such as `<TENANT>`,
`<USER>` and `<SITE>`, in every form it knows (for example the user's OneDrive
address). A failed test therefore still shows the planner's message:

```
[WARNING] User '<USER>' was not found in the tenant. Skipped.
```

To see the output without placeholders, rerun locally with
`MP_IT_RAW_OUTPUT=1`. Add `MP_IT_KEEP_FILES=1` to keep the planner's reports and
logs, which are otherwise deleted when the run ends.

## Credentials

| Variable | Use |
| --- | --- |
| `M365_TENANT_ID`, `M365_CLIENT_ID`, `M365_CLIENT_SECRET` | Used by every test |
| `MP_IT_INPUT_DIR` | Folder holding the input CSV files. See "What to scan" above. |
| `MP_IT_REQUIRE_CERTIFICATE=1` | Stop a shallow scan when the certificate files are missing, instead of letting the planner create a new one. Set this in CI. |
| `MP_IT_CERTIFICATE_DIR` | Folder holding the registered `certificate.pem` and `passkey.pfx`, for shallow scan. |
| `MP_IT_RAW_OUTPUT=1` | Print the planner's output as it is, without placeholders. For local debugging only. |
| `MP_IT_KEEP_FILES=1` | Keep the scan outputs and logs after the run. For local debugging only. |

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
certificate and the planner would create a new, unregistered one. To avoid
that, set `MP_IT_CERTIFICATE_DIR` to a folder holding the two files; the tests
copy them into place before a shallow scan. With `MP_IT_REQUIRE_CERTIFICATE=1`
a missing certificate fails the test instead of creating a new one.

The certificate is valid for two years. `passkey.pfx` is encrypted with the
client secret, so rotating the client secret means creating and uploading a new
certificate as well.

The shallow scan tests run the planner's own certificate check first and fail
with its message if Microsoft does not accept the certificate.

## Failure handling tests

The planner reports a failure on a queue instead of raising, so a failed scan
can look like a passed one. `failure_handling_test` makes scans fail on purpose
and checks that the failure is reported and no report is written:

- a wrong client secret, for each planner;
- a shallow scan whose certificate is not registered on the app;
- a shallow scan with no certificate files where one is required.

The certificate tests give the planner an empty temporary folder to keep its
certificate in, so the registered certificate is not touched.

## How the tests drive the planner

`planner_runner.py` creates the planner's window object, sets its variables in
code, and calls `execute_migration_scan()` directly. The dialogs in
`start_scan()` are skipped. The planner reports failures on a queue instead of
raising, so every scan test first checks that the queue holds no error.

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

`ci_setup.py` writes the input CSV files and the certificate files from those
secrets into a temporary folder before the tests, and removes them afterwards.
To encode a certificate file, run `base64 -w0 passkey.pfx` on Linux or
`base64 -i passkey.pfx` on macOS.

## Adding another tool

`harness.py` does not depend on the planner. It reads credentials and the input
CSV files, and runs a runner module in a child process. To cover another tool,
add a runner module for it next to `planner_runner.py`, and a test module that
calls it. `redaction.py` is shared as well.
