# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""The constants of the integration tests, in one place.

They are grouped: what all the tests share first, then one section for each
planner. When the planner changes the name or the columns of a file it writes,
this is the file to update.
"""

import base64
import os
import re

# ---------------------------------------------------------------------------
# Folders and input files
# ---------------------------------------------------------------------------

# The folder that holds the planner's code: two levels above this file.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# The folder the tests read the input CSV files below from. CI writes them
# there before the tests. They name the test tenant, so they are not checked in.
INPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "inputs")
# The CSV file each scan is started with. It is the file a person would choose
# with "Upload CSV", and it names one user or one site.
# tests/integration/example_inputs/ has an example of each.
EXCHANGE_INPUT = "exchange_input.csv"
CHAT_INPUT = "chat_input.csv"
SHAREPOINT_INPUT = "files_sharepoint_input.csv"
ONEDRIVE_INPUT = "files_onedrive_input.csv"
# "utf-8-sig" also reads plain UTF-8, and drops the marker some Windows tools
# put at the start of a file, which would otherwise end up in the first header.
CSV_ENCODING = "utf-8-sig"

# ---------------------------------------------------------------------------
# Environment variables
# ---------------------------------------------------------------------------

# The environment variables that hold the test app's credentials.
TENANT_ID_ENV = "M365_TENANT_ID"
CLIENT_ID_ENV = "M365_CLIENT_ID"
CLIENT_SECRET_ENV = "M365_CLIENT_SECRET"
# Set this environment variable to keep the scans' output folders for debugging.
KEEP_FILES_ENV = "MP_IT_KEEP_FILES"
# Set this environment variable to see the planner's output as it is, without
# placeholders, when debugging locally.
RAW_OUTPUT_ENV = "MP_IT_RAW_OUTPUT"

# ---------------------------------------------------------------------------
# Placeholders (redaction)
# ---------------------------------------------------------------------------

# What replaces each tenant detail in anything the tests print.
SECRET_PLACEHOLDER = "<SECRET>"
TENANT_ID_PLACEHOLDER = "<TENANT_ID>"
CLIENT_ID_PLACEHOLDER = "<CLIENT_ID>"
TENANT_PLACEHOLDER = "<TENANT>"
USER_PLACEHOLDER = "<USER>"
SITE_PLACEHOLDER = "<SITE>"
# Shown for an entry that none of the above replaced, so no name is printed.
OTHER_PLACEHOLDER = "<OTHER>"
# A value shorter than this is not replaced: it is too likely to match
# ordinary words.
REDACTION_MIN_LENGTH = 4

# ---------------------------------------------------------------------------
# Made-up values for the offline tests (redaction_test)
# ---------------------------------------------------------------------------

REDACTION_TEST_CREDENTIALS = {
    "TENANT_ID": "11111111-2222-3333-4444-555555555555",
    "CLIENT_ID": "abcde123-0000-0000-0000-000000000000",
    "CLIENT_SECRET": "s3cr~et.Value+1",
}
REDACTION_TEST_USER = "Test.User1@contoso.onmicrosoft.com"
REDACTION_TEST_SITE = "https://contoso.sharepoint.com/sites/IntegrationTestSite"

# ---------------------------------------------------------------------------
# What every planner writes
# ---------------------------------------------------------------------------

# The planner writes a failure for one mailbox, site or team to its run log and
# carries on, so the scan still reports completion. Some of those lines have an
# [ERROR] or [WARNING] tag; others only say it in words, for example "Error
# encountered in batch response ...". So a log line counts as a problem when
# it has one of these words, in any case. "Failed" as a counter label, as in
# "Failed: 0/1" and "Failed DLs: 0", is part of a healthy scan's summary and
# does not count.
LOG_PROBLEM_PATTERN = re.compile(r"\b(error|exception|fatal|warning)\b|\bfailed\b(?!\s*(:|DLs))", re.IGNORECASE)
# The planner logs each retry of a request with the word "Retrying", and the
# scan still succeeds. Those lines are not problems.
LOG_RETRY_PATTERN = re.compile(r"\bretrying\b", re.IGNORECASE)
# The planners name their batch files Batch1.csv, Batch2.csv and so on, and
# name the batch "Batch 1", "Batch 2" in the report's Suggested Batch column.
BATCH_FILE_PATTERN = re.compile(r"^Batch(\d+)\.csv$")
BATCH_NAME_PATTERN = re.compile(r"^Batch (\d+)$")
# The report column that names the batch of each row.
SUGGESTED_BATCH_COLUMN = "Suggested Batch"

# ---------------------------------------------------------------------------
# Running a scan (planner_runner)
# ---------------------------------------------------------------------------

# The value types of the planner's summary that the tests keep. The summary
# also holds large tables, which no test reads.
SUMMARY_VALUE_TYPES = (bool, int, float, str)
# How often and how long to wait when Microsoft throttles the certificate
# check of a Files shallow scan.
CERTIFICATE_CHECK_ATTEMPTS = 4
CERTIFICATE_CHECK_WAIT_SECONDS = 60
# How much of what the planner printed is shown when a scan crashes.
PRINTED_TAIL_CHARS = 2000

# ---------------------------------------------------------------------------
# Exchange Online planner
# ---------------------------------------------------------------------------

# The report the planner writes for a scan: outputs/<timestamp>/user_report_<timestamp>.csv.
EXCHANGE_REPORT_PREFIX = "user_report_"
# The report's columns, as the planner writes them with its default sources
# selected. The count columns depend on which sources are ticked.
EXCHANGE_REPORT_HEADER = [
    "Email Id", "Other Aliases", "Suggested Batch", "Type", "Email Count", "Contact Count",
    "Calendar Count", "Calendar Event Count", "In Place Archive Count", "Shared Mail Count",
    "Group Post Count", "Group Thread Count",
]
# The column that holds the mailbox, in the report and in the input CSV.
EXCHANGE_EMAIL_COLUMN = "Email Id"
# The folder of batch files inside the output folder, and their one column.
EXCHANGE_BATCH_FOLDER = "suggested batches"
EXCHANGE_BATCH_HEADER = ["Source Exchange Email"]
# The file, next to the input CSV, that holds the values the report must have.
EXCHANGE_EXPECTED = "exchange_expected.csv"

# ---------------------------------------------------------------------------
# Teams and Chat planner
# ---------------------------------------------------------------------------

# The columns of the input CSV that hold the entry and whether it is a user or a team.
CHAT_INPUT_ID_COLUMN = "Email or Team ID"
CHAT_INPUT_TYPE_COLUMN = "Type"
# The same two columns in the planner's report and batch files.
CHAT_ID_COLUMN = "Source MicrosoftTeamsID"
CHAT_TYPE_COLUMN = "Source Type"
# The folder of batch files inside the output folder, and their columns.
CHAT_BATCH_FOLDER = "suggested batches"
CHAT_BATCH_HEADER = [CHAT_ID_COLUMN, CHAT_TYPE_COLUMN]
# The report the planner writes for a scan: outputs/<timestamp>/teams_report_<timestamp>.csv.
CHAT_REPORT_PREFIX = "teams_report_"
# The report's columns.
CHAT_REPORT_HEADER = [CHAT_ID_COLUMN, CHAT_TYPE_COLUMN, "Name", SUGGESTED_BATCH_COLUMN]
# The planner settings for the deep scan. It reads every message (100%
# sampling), so the whole scan path runs.
CHAT_DEEP_SCAN_OPTIONS = {"mode": "sampling", "sample_percentage": 100.0}
# The planner settings for the "Last 6 Months" scan.
CHAT_LAST_SIX_MONTHS_OPTIONS = {"mode": "heuristics"}

# ---------------------------------------------------------------------------
# Files planner (SharePoint and OneDrive)
# ---------------------------------------------------------------------------

# The one column of the input CSV: the site or user to scan.
FILES_INPUT_COLUMN = "Entity"
# The folder of batch files inside the output folder, and their one column.
FILES_BATCH_FOLDER = "suggested_batches"
FILES_BATCH_HEADER = ["Entity"]
# The report the planner writes for a scan: outputs/<timestamp>/site_report_<timestamp>.csv.
FILES_REPORT_PREFIX = "site_report_"
# The report column that holds the site, and the one that counts its document libraries.
FILES_SITE_COLUMN = "Site URL/Name"
FILES_LIBRARY_COUNT_COLUMN = "DL Count"
# The report's columns for a deep scan, with the planner's default settings.
FILES_REPORT_HEADER = [
    FILES_SITE_COLUMN, "Subsite Count", FILES_LIBRARY_COUNT_COLUMN, "List Count", "Folder Count", "File Count",
    "Shortcut Count", "Folder Count > Depth Limit 100", "File Count > Depth Limit 100",
    "Entities with > 500k item count", "Corpus Size", SUGGESTED_BATCH_COLUMN,
]
# A shallow scan adds this column after the library count: the libraries it could not read.
FILES_FAILED_LIBRARIES_COLUMN = "Failed DL Count"
# The planner tick-boxes that go with each input file: a list of sites is
# scanned as SharePoint sites, a list of users as personal (OneDrive) sites.
FILES_INPUT_OPTIONS = {
    SHAREPOINT_INPUT: {"include_team_sites": True, "include_personal_sites": False},
    ONEDRIVE_INPUT: {"include_team_sites": False, "include_personal_sites": True},
}
# The file that holds the values the report must have, for each input file and
# scan mode: (input file, shallow scan). A deep and a shallow scan each have
# their own, because their reports differ: a shallow scan has one more column
# and writes N/A where it does not count.
FILES_EXPECTED = {
    (SHAREPOINT_INPUT, False): "files_sharepoint_deep_expected.csv",
    (SHAREPOINT_INPUT, True): "files_sharepoint_shallow_expected.csv",
    (ONEDRIVE_INPUT, False): "files_onedrive_deep_expected.csv",
    (ONEDRIVE_INPUT, True): "files_onedrive_shallow_expected.csv",
}

# ---------------------------------------------------------------------------
# CI setup (ci_setup)
# ---------------------------------------------------------------------------

# The checked-in example of each input CSV. It has the header the planner expects.
EXAMPLE_INPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "example_inputs")
# The variable that holds the user or site to scan, and the input CSV it goes into.
CI_ENTRY_VARIABLES = {
    "MP_IT_EXCHANGE_USER": EXCHANGE_INPUT,
    "MP_IT_CHAT_USER": CHAT_INPUT,
    "MP_IT_SHAREPOINT_SITE": SHAREPOINT_INPUT,
    "MP_IT_ONEDRIVE_USER": ONEDRIVE_INPUT,
}
# The certificate files, base64-encoded because a CI secret can only hold text.
CI_CERTIFICATE_VARIABLES = {
    "MP_IT_CERTIFICATE_PEM_B64": "certificate.pem",
    "MP_IT_PASSKEY_PFX_B64": "passkey.pfx",
}
# The variable that holds the text of an expected values file, and that file.
CI_EXPECTED_VARIABLES = {
    "MP_IT_EXCHANGE_EXPECTED": EXCHANGE_EXPECTED,
    "MP_IT_SHAREPOINT_DEEP_EXPECTED": FILES_EXPECTED[(SHAREPOINT_INPUT, False)],
    "MP_IT_SHAREPOINT_SHALLOW_EXPECTED": FILES_EXPECTED[(SHAREPOINT_INPUT, True)],
    "MP_IT_ONEDRIVE_DEEP_EXPECTED": FILES_EXPECTED[(ONEDRIVE_INPUT, False)],
    "MP_IT_ONEDRIVE_SHALLOW_EXPECTED": FILES_EXPECTED[(ONEDRIVE_INPUT, True)],
}
# The planner names its certificate folder after these two. The client secret
# is not needed by the setup script and is not read.
CI_ID_VARIABLES = (TENANT_ID_ENV, CLIENT_ID_ENV)

# ---------------------------------------------------------------------------
# Made-up values for the offline tests (ci_setup_test)
# ---------------------------------------------------------------------------

# Stands in for the key file: every byte value, to show none is altered.
CI_TEST_KEY_FILE = bytes(range(256))
# Made-up IDs. The planner's certificate folder is named after them.
CI_TEST_TENANT_ID = "00000000-0000-0000-0000-000000000001"
CI_TEST_CLIENT_ID = "00000000-0000-0000-0000-000000000002"
# The variables CI passes to the setup script, with made-up values.
CI_TEST_ENVIRONMENT = {
    TENANT_ID_ENV: CI_TEST_TENANT_ID,
    CLIENT_ID_ENV: CI_TEST_CLIENT_ID,
    "MP_IT_EXCHANGE_USER": "mail.user@contoso.onmicrosoft.com",
    "MP_IT_CHAT_USER": "chat.user@contoso.onmicrosoft.com",
    "MP_IT_SHAREPOINT_SITE": "https://contoso.sharepoint.com/sites/TestSite",
    "MP_IT_ONEDRIVE_USER": "drive.user@contoso.onmicrosoft.com",
    "MP_IT_CERTIFICATE_PEM_B64": base64.b64encode(b"-----BEGIN CERTIFICATE-----\n").decode(),
    "MP_IT_PASSKEY_PFX_B64": base64.b64encode(CI_TEST_KEY_FILE).decode(),
    "MP_IT_EXCHANGE_EXPECTED": "Email Id,Email Count\nmail.user@contoso.onmicrosoft.com,5\n",
    "MP_IT_SHAREPOINT_DEEP_EXPECTED": "Site URL/Name,File Count\nhttps://contoso.sharepoint.com/sites/TestSite,12\n",
    "MP_IT_SHAREPOINT_SHALLOW_EXPECTED": "Site URL/Name,File Count\nhttps://contoso.sharepoint.com/sites/TestSite,12\n",
    "MP_IT_ONEDRIVE_DEEP_EXPECTED": "Site URL/Name,File Count\nhttps://contoso-my.sharepoint.com/personal/u1,3\n",
    "MP_IT_ONEDRIVE_SHALLOW_EXPECTED": "Site URL/Name,File Count\nhttps://contoso-my.sharepoint.com/personal/u1,3\n",
}
