#!/usr/bin/env bash
# Makes dist/lessormq-VERSION-linux-ARCH.deb, with Go and dpkg-deb: the binary, the
# configuration file and the systemd units of server/packaging.
#
#   tools/build-deb.sh                          for this machine, with the version of the last tag
#   ARCH=arm64 VERSION=0.5.0 tools/build-deb.sh
set -euo pipefail
umask 022
cd "$(dirname "$0")/.."

ARCH=${ARCH:-$(go env GOARCH)}
if [ -z "${VERSION:-}" ] && ! VERSION=$(git describe --tags --exact-match --match '[0-9]*' 2>/dev/null); then
  VERSION=$(git describe --tags --abbrev=0 --match '[0-9]*')+git$(git log -1 --format=%cd --date=format:%Y%m%d%H%M%S).$(git rev-parse --short HEAD)
fi

root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
chmod 755 "$root"
doc=$root/usr/share/doc/lessormq
mkdir -p "$root/DEBIAN" "$root/usr/bin" "$root/usr/lib/systemd/system" "$root/usr/share/lessormq" "$doc" dist

export CGO_ENABLED=0 GOOS=linux GOARCH=$ARCH
(cd server && go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o "$root/usr/bin/lessormq" ./cmd/lessormq)
install -m 0644 server/packaging/lessormq.conf "$root/usr/share/lessormq/"
for unit in server/packaging/systemd/*; do
  # The tarball goes to /usr/local, a package does not.
  sed 's|/usr/local/bin/|/usr/bin/|' "$unit" >"$root/usr/lib/systemd/system/$(basename "$unit")"
done

# The licenses of everything in the program, which have to come along.
{
  printf 'LessorMQ, https://github.com/gsid-nl/lessormq\n\n'
  cat LICENSE
  (cd server && go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/lessormq) | sort -u |
    while read -r module version dir; do
      printf '\n%s\n\nThis program contains %s %s, https://%s, with this license:\n\n' "$(printf '=%.0s' {1..78})" "$module" "$version" "$module"
      cat "$dir"/LICENSE*
    done
  printf '\n%s\n\nThis program contains the standard library of Go, with this license:\n\n' "$(printf '=%.0s' {1..78})"
  cat "$(cd server && go list -m -f '{{.Dir}}' golang.org/x/sys)/LICENSE"
} >"$doc/copyright"

# To Debian, 0.5.0-rc.1 would come after 0.5.0.
size=$(du -sk --exclude=DEBIAN "$root" | cut -f1)
sed -e "s/@VERSION@/${VERSION//-/\~}/" -e "s/@ARCH@/$ARCH/" -e "s/@SIZE@/$size/" server/packaging/debian/control >"$root/DEBIAN/control"
install -m 0755 server/packaging/debian/postinst server/packaging/debian/prerm server/packaging/debian/postrm "$root/DEBIAN/"

deb=dist/lessormq-$VERSION-linux-$ARCH.deb
dpkg-deb --root-owner-group -Zxz --build "$root" "$deb" >/dev/null
echo "$deb"
