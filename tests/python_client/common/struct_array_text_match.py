# Licensed to the LF AI & Data foundation under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Read StructArray text-match markers from MilvusClient.describe_collection()."""


def has_array_text_match_markers(desc: dict, struct_name: str, *names: str) -> bool:
    """Check all requested children on the same public struct field."""
    for field in desc["fields"]:
        if field["name"] == struct_name:
            children = {child["name"]: child for child in field["struct_fields"]}
            return all(children.get(name, {}).get("params", {}).get("__array_text_match__") == "true" for name in names)
    return False
