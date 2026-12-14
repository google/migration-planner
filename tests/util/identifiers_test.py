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

"""Unit tests for tenant and client ID validation."""

import re
import unittest

from util import identifiers

TENANT_GUID = "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"
CLIENT_GUID = "11111111-2222-3333-4444-555555555555"


class ClientIdTest(unittest.TestCase):

  def test_normalizes_guid(self):
    self.assertEqual(
        identifiers.normalize_client_id(f"  {CLIENT_GUID.upper()} "),
        CLIENT_GUID.lower(),
    )

  def test_rejects_non_canonical_values(self):
    for value in (
        "",
        "client-1",
        CLIENT_GUID.replace("-", ""),
        "{" + CLIENT_GUID + "}",
        "urn:uuid:" + CLIENT_GUID,
        CLIENT_GUID[:-1] + "g",
        CLIENT_GUID + "/..",
        None,
        12345,
    ):
      with self.assertRaises(ValueError, msg=repr(value)):
        identifiers.normalize_client_id(value)


class TenantIdTest(unittest.TestCase):

  def test_accepts_guid_and_domains(self):
    self.assertEqual(
        identifiers.normalize_tenant_id(TENANT_GUID), TENANT_GUID.lower()
    )
    self.assertEqual(
        identifiers.normalize_tenant_id(" Contoso.OnMicrosoft.com "),
        "contoso.onmicrosoft.com",
    )
    self.assertEqual(
        identifiers.normalize_tenant_id("contoso.onmicrosoft.us"),
        "contoso.onmicrosoft.us",
    )
    self.assertEqual(
        identifiers.normalize_tenant_id("b\u00fccher.example"),
        "xn--bcher-kva.example",
    )

  def test_rejects_invalid_tenants(self):
    for value in (
        "",
        "   ",
        "common",
        "organizations",
        "consumers",
        "contoso",
        "tenant",
        "contoso..com",
        "-contoso.com",
        "contoso-.com",
        "../etc/passwd",
        "a/b.com",
        "contoso.com/",
        "contoso.com\\x",
        "a b.com",
        "contoso.c",
        "contoso.123",
        "x" * 64 + ".com",
        ("a" * 60 + ".") * 5 + "com",
        None,
    ):
      with self.assertRaises(ValueError, msg=repr(value)):
        identifiers.normalize_tenant_id(value)


class FindIdentifierErrorTest(unittest.TestCase):

  def test_reports_first_invalid_identifier(self):
    self.assertIsNone(
        identifiers.find_identifier_error(TENANT_GUID, [CLIENT_GUID])
    )
    self.assertEqual(
        identifiers.find_identifier_error("tenant", [CLIENT_GUID]),
        identifiers.TENANT_ID_HINT,
    )
    self.assertEqual(
        identifiers.find_identifier_error(
            "contoso.onmicrosoft.com", [CLIENT_GUID, "client-2"]
        ),
        identifiers.CLIENT_ID_HINT,
    )


class CertificateStorageKeyTest(unittest.TestCase):

  def test_guid_tenant_key(self):
    self.assertEqual(
        identifiers.certificate_storage_key(TENANT_GUID, CLIENT_GUID.upper()),
        f"{TENANT_GUID.lower()}_{CLIENT_GUID.lower()}",
    )

  def test_domain_tenant_key_is_hashed_and_stable(self):
    key = identifiers.certificate_storage_key("Contoso.com", CLIENT_GUID)
    self.assertRegex(key, r"^[0-9a-f]{32}_" + re.escape(CLIENT_GUID) + "$")
    self.assertEqual(
        key, identifiers.certificate_storage_key("contoso.com", CLIENT_GUID)
    )
    self.assertNotIn("contoso", key)

  def test_rejects_invalid_ids(self):
    with self.assertRaises(ValueError):
      identifiers.certificate_storage_key("../tenant", CLIENT_GUID)
    with self.assertRaises(ValueError):
      identifiers.certificate_storage_key(TENANT_GUID, "client/../x")


if __name__ == "__main__":
  unittest.main()
