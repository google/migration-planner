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
"""Replaces tenant details with placeholders in anything the tests print.

The tests run on a public repository, where anyone can read the CI logs. The
CI system replaces a stored secret with *** in the logs, but only where the log
contains exactly the stored text. The planner also prints the same details in
other forms, which the CI system does not recognise. For example, if the stored
secrets are the user user1@contoso.onmicrosoft.com and the site
https://contoso.sharepoint.com/sites/TestSite, these would still be shown:

  .../personal/user1_contoso_onmicrosoft_com/...   the user's OneDrive address
  contoso.sharepoint.com                           the tenant, in any address
  USER1@contoso.onmicrosoft.com                    the user, in another case

So before a test prints anything a tool wrote, each of these forms is replaced
with a placeholder such as <USER>, <SITE> or <TENANT>.

Set MP_IT_RAW_OUTPUT=1 to see the output as it is when debugging locally.
"""

import os
import re
import urllib.parse
from typing import Callable, Dict, Iterable, List

RAW_OUTPUT_ENV = "MP_IT_RAW_OUTPUT"
SECRET, TENANT_ID, CLIENT_ID = "<SECRET>", "<TENANT_ID>", "<CLIENT_ID>"
TENANT, USER, SITE, OTHER = "<TENANT>", "<USER>", "<SITE>", "<OTHER>"
# Shorter values are too likely to match ordinary words.
_MIN_LENGTH = 4


def _url_encoded(value: str) -> str:
  return urllib.parse.quote(value, safe="")


def _user_forms(email: str) -> List[str]:
  """The ways a user's email address can appear in the planner's output."""
  return [
      email,
      _url_encoded(email),
      re.sub(r"[^A-Za-z0-9]", "_", email),  # As in a OneDrive address.
      email.split("@")[0],
  ]


def _site_forms(url: str) -> List[str]:
  """The ways a site's address can appear in the planner's output."""
  url = url.rstrip("/")
  path = urllib.parse.urlparse(url).path.rstrip("/")  # For example /sites/TestSite.
  forms = [url, _url_encoded(url)]
  if path:
    forms += [path, path.rsplit("/", 1)[-1]]
  return forms


def _tenant_forms(name: str) -> List[str]:
  """The ways a tenant's name (the "contoso" of its addresses) can appear."""
  return [
      f"{name}.onmicrosoft.com", f"{name}-my.sharepoint.com", f"{name}-admin.sharepoint.com",
      f"{name}.sharepoint.com", f"{name}_onmicrosoft_com", name,
  ]


def _tenant_name(entry: str) -> str:
  """Returns the tenant's name from a user's email address or a site's address."""
  if _is_site(entry):
    host = urllib.parse.urlparse(entry).netloc  # contoso.sharepoint.com or contoso-my.sharepoint.com
    return re.sub(r"-(my|admin)$", "", host.split(".")[0])
  return entry.split("@")[1].split(".")[0]  # user1@contoso.onmicrosoft.com


def _is_site(entry: str) -> bool:
  return entry.lower().startswith("http")


def build(credentials: Dict[str, str], entries: Iterable[str], secrets: Iterable[str] = ()) -> Callable[[str], str]:
  """Returns a function that replaces tenant details in a text with placeholders.

  Args:
    credentials: TENANT_ID, CLIENT_ID and CLIENT_SECRET.
    entries: The users (email addresses) and sites (web addresses) being scanned.
    secrets: Any other secret values to hide, such as a deliberately wrong one.
  """
  if os.environ.get(RAW_OUTPUT_ENV):
    return str

  # Each text to look for, in lower case, and the placeholder that replaces it.
  placeholders: Dict[str, str] = {}

  def add(forms: Iterable[str], placeholder: str) -> None:
    for form in forms:
      if len(form) >= _MIN_LENGTH:
        placeholders.setdefault(form.lower(), placeholder)

  for secret in (credentials["CLIENT_SECRET"], *secrets):
    if secret:
      add([secret, _url_encoded(secret)], SECRET)
  add([credentials["TENANT_ID"]], TENANT_ID)
  add([credentials["CLIENT_ID"]], CLIENT_ID)
  entries = [str(entry).strip() for entry in entries]
  entries = [entry for entry in entries if _is_site(entry) or "@" in entry]
  for entry in entries:
    if _is_site(entry):
      add(_site_forms(entry), SITE)
    else:
      add(_user_forms(entry), USER)
  for entry in entries:
    add(_tenant_forms(_tenant_name(entry)), TENANT)

  # One pass over the text, ignoring case. The longest text is tried first, so
  # a whole address is replaced before a part of it.
  longest_first = sorted(placeholders, key=len, reverse=True)
  pattern = re.compile("|".join(re.escape(text) for text in longest_first), re.IGNORECASE)
  # A crash report shows file paths, which include the name of the local user.
  home = os.path.expanduser("~")

  def redact(text: str) -> str:
    text = pattern.sub(lambda match: placeholders[match.group(0).lower()], str(text))
    return text.replace(home, "<HOME>") if len(home) > 1 else text

  return redact
