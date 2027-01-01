#!/usr/bin/env bash
# Formats every C++ file, or with --check only reports what is not formatted.
# Different clang-format versions disagree, so use the one CI uses:
#   pip install clang-format==19.1.7
set -euo pipefail
cd "$(dirname "$0")/.."

wanted=19.1.7
clang_format="${CLANG_FORMAT:-clang-format}"

if ! command -v "$clang_format" > /dev/null; then
  echo "clang-format not found. Install it with: pip install clang-format==$wanted" >&2
  exit 2
fi
if ! "$clang_format" --version | grep -qF "$wanted"; then
  echo "note: CI uses clang-format $wanted, this is $("$clang_format" --version)" >&2
fi

mapfile -t files < <(find src client cli bench fuzz tests -type f \( -name '*.h' -o -name '*.cpp' \) | sort)

case "${1:-}" in
  "") "$clang_format" -i "${files[@]}" && echo "formatted ${#files[@]} files" ;;
  --check) "$clang_format" --dry-run -Werror "${files[@]}" && echo "${#files[@]} files are formatted" ;;
  *) echo "usage: scripts/format.sh [--check]" >&2; exit 2 ;;
esac
