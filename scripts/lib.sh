# Shared by every lab script: settings from .env, a few helpers. Source it, do not run it.
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[ -f "$REPO/.env" ] || { echo "No .env found: copy .env.example to .env and fill it in." >&2; exit 1; }
set -a; . "$REPO/.env"; set +a
: "${BQP_BUCKET:=$BQP_PROJECT-northlight-raw}" "${BQP_BQ_LOCATION:=EU}" "${BQP_REGION:=europe-west4}"
export BQP_BUCKET BQP_BQ_LOCATION BQP_REGION
[ -n "${GCLOUD_CONFIG:-}" ] && export CLOUDSDK_ACTIVE_CONFIG_NAME="$GCLOUD_CONFIG"
# Client libraries bill API quota to this project (matters when you sign in as a user, not a service account)
export GOOGLE_CLOUD_QUOTA_PROJECT="$BQP_PROJECT"
if [ -n "${BQP_CA_BUNDLE:-}" ]; then
  export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$BQP_CA_BUNDLE" REQUESTS_CA_BUNDLE="$BQP_CA_BUNDLE" SSL_CERT_FILE="$BQP_CA_BUNDLE"
fi
if [ -x "$REPO/.venv/Scripts/python.exe" ]; then PY="$REPO/.venv/Scripts/python.exe"; else PY="$REPO/.venv/bin/python"; fi
export PYTHONPATH="$REPO" PYTHONIOENCODING=utf-8

say() { printf '\n== %s\n' "$*"; }
py()  { "$PY" -W ignore "$@"; }
# Everything a lab prints goes through this, so a recorded output never carries your project id, project number,
# organisation, billing account, an email address or a home path.
hide_project() {
  local unbuffered=-l; sed --version >/dev/null 2>&1 && unbuffered=-u   # GNU sed says -u, BSD sed says -l
  local e=(-e "s/$BQP_PROJECT/your-project-id/g")
  [ -n "${BQP_PROJECT_NUMBER:-}" ] && e+=(-e "s/$BQP_PROJECT_NUMBER/123456789012/g")
  [ -n "${BQP_ORG:-}" ] && e+=(-e "s/$BQP_ORG[-a-z]*/your-org/g")
  [ -n "${BQP_BILLING_ACCOUNT:-}" ] && e+=(-e "s/$BQP_BILLING_ACCOUNT/XXXXXX-XXXXXX-XXXXXX/g")
  e+=(-e 's/[A-Za-z0-9._%+-]*@\([a-z0-9-]*\)\.iam\.gserviceaccount\.com/SERVICE_ACCOUNT[\1]/g'
      -e 's/[A-Za-z0-9._%+-]*@developer\.gserviceaccount\.com/SERVICE_ACCOUNT[compute]/g'
      -e 's/[A-Za-z0-9._%+-]\+@[A-Za-z0-9-]\+\.[A-Za-z0-9.-]*[a-z]/USER@example.com/g'
      -e 's#[A-Za-z]:[\\/]\+Users[\\/]\+[^\\/]*#~#g' -e 's#/[a-z]/Users/[^/]*#~#g' -e 's#/home/[^/]*#~#g'
      -e "s/$(hostname)/your-machine/g")
  exec > >(sed "$unbuffered" "${e[@]}") 2>&1
  at_exit 'exec >&- 2>&-; wait'
}
# Run a command when the script ends, also after a failed step (newest first; the output is closed last)
_AT_EXIT=""
at_exit() { _AT_EXIT="$1${_AT_EXIT:+; $_AT_EXIT}"; trap "$_AT_EXIT" EXIT; }
