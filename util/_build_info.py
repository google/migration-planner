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

"""Static build metadata for Migration Planner provenance manifests.

The commit SHA and ref names for source archives are not stored here: they
live in util/build_archival.txt, which `git archive` fills in through
`.gitattributes` export-subst and which util/provenance.py reads as plain
text. Keeping export-subst out of this importable module means a ref name can
never alter executable code.

Bump TOOL_VERSION when tagging a release; archives built from a tagged commit
report the tag name instead.
"""

TOOL_NAME = "migration-planner"
TOOL_VERSION = "4.3.3"
