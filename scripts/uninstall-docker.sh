#!/bin/bash
# Copyright (C) 2026, Ferrosa, Inc.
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

# Remove Docker Desktop remnants that require sudo.
# Run: sudo bash scripts/uninstall-docker.sh

set -e

echo "Removing Docker CLI symlinks from /usr/local/bin..."
rm -f /usr/local/bin/docker
rm -f /usr/local/bin/docker-compose
rm -f /usr/local/bin/docker-credential-desktop
rm -f /usr/local/bin/docker-credential-ecr-login
rm -f /usr/local/bin/docker-credential-osxkeychain
rm -f /usr/local/bin/com.docker.cli
rm -f /usr/local/bin/kubectl.docker

echo "Removing protected Docker container directory..."
rm -rf "$HOME/Library/Containers/com.docker.docker"

echo "Docker fully removed."
