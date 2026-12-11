{ pkgs, lib, config, inputs, ... }:

let
  # Upstream `semantica-server` defaults to :8000. This lab host already
  # holds that port (optillm), so the peer listens on :8070.
  # Lattice slot after hermes :50651. Signals ServerQuery PEERS publishes it
  # from the lab peer-contract as <advertise-host>:50751.
  # Postgres :5588 is this peer's admin database. Heavy tables are Kudu
  # tier0 in the Signals warehouse, via the Signals-built impala_fdw.
  httpPort = 8070;
  enginePort = 50751;
  pgPort = 5588;
  signalsRoot = "${builtins.getEnv "HOME"}/local/src/wxs/signals";
  # Shared lab credential, written once. processes.engine waits until
  # processes.semantica is ready (unsuffixed after defaults to @ready), and
  # this file is written before that probe, so the engine only reads it.
  provisionApiKey = ''
    key_file="${config.devenv.root}/.devenv/state/semantica-api.key"
    mkdir -p "$(dirname "$key_file")"
    if [[ ! -s "$key_file" ]]; then
      # Redirect keeps the mode of an existing empty file, so set 0600 here.
      (umask 077; python -c 'import secrets; print(secrets.token_urlsafe(32), end="")' > "$key_file")
      chmod 600 "$key_file"
    fi
    SEMANTICA_API_KEY="$(<"$key_file")"
    export SEMANTICA_API_KEY
    if [[ -z "$SEMANTICA_API_KEY" ]]; then
      echo "refusing to start without a lab API key" >&2
      exit 1
    fi
  '';
in
{
  env.SEMANTICA_HOST = "0.0.0.0";
  env.SEMANTICA_PORT = toString httpPort;
  # Loopback URLs. The engine rewrites them onto SIGNALS_ADVERTISE_HOST
  # (signals-protocol surfaces.md). Binding the product on 0.0.0.0 makes
  # that rewritten URL reachable.
  env.SEMANTICA_PRIMARY_UI = "http://127.0.0.1:${toString httpPort}/";
  env.SEMANTICA_HEALTH_URL = "http://127.0.0.1:${toString httpPort}/health";
  env.SIGNALS_ENGINE_PORT = toString enginePort;
  # 0.0.0.0 leaves advertise_host empty so the library resolver publishes
  # SIGNALS_ADVERTISE_HOST. A loopback bind would force 127.0.0.1.
  env.SIGNALS_ENGINE_BIND = "0.0.0.0";
  env.SIGNALS_ENGINE_ANNOUNCE = "1";

  # This Postgres is an FDW client. KRB5_CONFIG is what the postmaster's
  # backends use for kudu_scan kinit. The .so is the Signals build.
  env.SIGNALS_ROOT = signalsRoot;
  env.KRB5_CONFIG = "${signalsRoot}/.devenv/kdc/krb5.conf";
  env.LD_LIBRARY_PATH = lib.makeLibraryPath [
    pkgs.krb5.lib
    pkgs.openssl.out
  ] + ":${signalsRoot}/.devenv/impala/lib";
  env.SEMANTICA_DATABASE_URL = "postgresql://127.0.0.1:${toString pgPort}/semantica";
  # Password login for user principal zndx. SPNEGO is offered, not required.
  # The warehouse keytab is the semantica service principal, not signals.
  env.SEMANTICA_LOGIN_REALM = "DEV.VISTA.ZNDX.ORG";
  env.SEMANTICA_LOGIN_USER = "zndx";
  env.SEMANTICA_SPNEGO_KEYTAB = "${signalsRoot}/.devenv/kdc/http.keytab";
  env.SEMANTICA_SPNEGO_HOST = "tinybox.dev.vista.zndx.org";
  env.SEMANTICA_CORS_ORIGINS = "http://localhost:5173,http://127.0.0.1:5173,http://127.0.0.1:${toString httpPort},http://tinybox.dev.vista.zndx.org:${toString httpPort}";

  services.postgres = {
    enable = true;
    package = pkgs.postgresql_16;
    port = pgPort;
    listen_addresses = "127.0.0.1";
    initialDatabases = [ { name = "semantica"; } ];
  };

  packages = with pkgs; [
    git
    gh
    jq
    krb5
    ripgrep
    grpcurl
    curl
    uv
  ];

  # The explorer is the JavaScript project. npm ci stays in processes.frontend
  # (npm.install would run `npm install` from the shell, not `npm ci`).
  languages.javascript = {
    enable = true;
    directory = "./explorer";
    package = pkgs.nodejs_22;
    npm.enable = true;
  };

  languages.python = {
    enable = true;
    package = pkgs.python312;
    uv.enable = true;
    uv.sync.enable = true;
    # signals-engine is the lattice extra (Python >=3.11). explorer brings
    # fastapi and uvicorn for semantica-server. The devenv venv is
    # .devenv/state/venv, not the project .venv.
    # shacl installs pyshacl so Explorer SHACL Studio can validate, not only parse.
    uv.sync.extras = [ "signals" "explorer" "warehouse" "shacl" ];
    venv.enable = true;
  };

  # devenv 2.1 supervises with the native process manager. Readiness is
  # `ready`, and ordering is `after`, not process-compose probes.
  # One-shot: install the Signals FDW, create admin tables, create the Kudu
  # tier0 tables with signals_kudu_create, then the foreign tables.
  processes.warehouse = {
    exec = ''
      set -euo pipefail
      export SIGNALS_ROOT="''${SIGNALS_ROOT:-$HOME/local/src/wxs/signals}"
      export KRB5_CONFIG="''${KRB5_CONFIG:-$SIGNALS_ROOT/.devenv/kdc/krb5.conf}"
      export PGHOST="''${PGHOST:-127.0.0.1}"
      export PGPORT="''${PGPORT:-${toString pgPort}}"
      export PGDATABASE="''${PGDATABASE:-semantica}"
      exec ${config.devenv.root}/scripts/warehouse/install_impala_fdw.sh
    '';
    cwd = config.devenv.root;
    after = [ "devenv:processes:postgres" ];
    restart.on = "never";
  };

  # The HTTP process serves semantica/static/index.html. That tree is
  # gitignored, so build it here. Vite writes the bundle; the server reads
  # it on each request.
  processes.frontend = {
    exec = ''
      set -euo pipefail
      cd explorer
      if [[ ! -d node_modules/vite ]]; then
        npm ci
      fi
      index=../semantica/static/index.html
      if [[ ! -f "$index" ]] || find src public index.html vite.config.ts package.json package-lock.json -newer "$index" -print -quit | grep -q .; then
        npm run build
      else
        echo "explorer bundle is current"
      fi
    '';
    cwd = config.devenv.root;
    restart.on = "never";
  };

  # Size caps for the SDG corpora. They are process-local so a devenv shell
  # still imports the library defaults (pytest builds a graph one node over
  # SEMANTICA_MAX_ANALYSIS_NODES). Measured against components/sdg-corpora:
  # catalog TBox 8,650 nodes / 9,629 edges; comprehensive TBox 15,280 nodes /
  # 13,103 edges (4,747 classes, 10,532 properties); shapes.ttl 4,293,614
  # bytes / 122,589 triples. Link-prediction nodes stay under 50,000.
  processes.semantica = {
    exec = ''
      ${provisionApiKey}
      export SEMANTICA_HOST="''${SEMANTICA_HOST:-0.0.0.0}"
      export SEMANTICA_PORT="''${SEMANTICA_PORT:-${toString httpPort}}"
      export SEMANTICA_DATABASE_URL="''${SEMANTICA_DATABASE_URL:-postgresql://''${PGHOST:-127.0.0.1}:''${PGPORT:-${toString pgPort}}/semantica}"
      export SEMANTICA_MAX_ANALYSIS_NODES="''${SEMANTICA_MAX_ANALYSIS_NODES:-100000}"
      export SEMANTICA_MAX_ENTITIES_PER_SIDE="''${SEMANTICA_MAX_ENTITIES_PER_SIDE:-25000}"
      export SEMANTICA_MAX_FETCH_BYTES="''${SEMANTICA_MAX_FETCH_BYTES:-67108864}"
      export SEMANTICA_MAX_VOCABULARY_BYTES="''${SEMANTICA_MAX_VOCABULARY_BYTES:-67108864}"
      export SEMANTICA_MAX_SHACL_TURTLE_BYTES="''${SEMANTICA_MAX_SHACL_TURTLE_BYTES:-33554432}"
      export SEMANTICA_MAX_SHACL_TRIPLES="''${SEMANTICA_MAX_SHACL_TRIPLES:-300000}"
      export SEMANTICA_MAX_SHACL_TIMEOUT="''${SEMANTICA_MAX_SHACL_TIMEOUT:-600}"
      export SEMANTICA_MAX_LINK_PREDICTION_NODES="''${SEMANTICA_MAX_LINK_PREDICTION_NODES:-40000}"
      export SEMANTICA_MAX_LINK_PREDICTION_EDGES="''${SEMANTICA_MAX_LINK_PREDICTION_EDGES:-100000}"
      psql "$SEMANTICA_DATABASE_URL" -v ON_ERROR_STOP=1 -c "SELECT 1 FROM warehouse.v_node LIMIT 0"
      exec uv run --extra explorer --extra warehouse --extra shacl semantica-server
    '';
    cwd = config.devenv.root;
    after = [
      "devenv:processes:warehouse@completed"
      "devenv:processes:frontend@completed"
    ];
    restart.on = "on_failure";
    ready = {
      http.get = {
        host = "127.0.0.1";
        port = httpPort;
        path = "/health";
      };
      initial_delay = 2;
      period = 5;
      probe_timeout = 4;
      failure_threshold = 36;
      timeout = 180;
    };
  };

  # Lattice peer. Starts after /health answers so the first announce names a
  # surface that is actually up. Not a directory: Announce stays on Aegir,
  # and the waffle reads this port from the peer-contract via Signals.
  processes.engine = {
    exec = ''
      ${provisionApiKey}
      export SIGNALS_ADVERTISE_HOST="''${SIGNALS_ADVERTISE_HOST:-''${SIGNALS_LATTICE_HOST:-tinybox.dev.vista.zndx.org}}"
      export SIGNALS_ENGINE_BIND="''${SIGNALS_ENGINE_BIND:-0.0.0.0}"
      export SIGNALS_ENGINE_PORT="''${SIGNALS_ENGINE_PORT:-${toString enginePort}}"
      export SEMANTICA_PRIMARY_UI="''${SEMANTICA_PRIMARY_UI:-http://127.0.0.1:${toString httpPort}/}"
      export SEMANTICA_HEALTH_URL="''${SEMANTICA_HEALTH_URL:-http://127.0.0.1:${toString httpPort}/health}"
      export SIGNALS_ENGINE_ANNOUNCE="''${SIGNALS_ENGINE_ANNOUNCE:-1}"
      export SEMANTICA_MAX_ANALYSIS_NODES="''${SEMANTICA_MAX_ANALYSIS_NODES:-100000}"
      export SEMANTICA_MAX_ENTITIES_PER_SIDE="''${SEMANTICA_MAX_ENTITIES_PER_SIDE:-25000}"
      export SEMANTICA_MAX_FETCH_BYTES="''${SEMANTICA_MAX_FETCH_BYTES:-67108864}"
      export SEMANTICA_MAX_VOCABULARY_BYTES="''${SEMANTICA_MAX_VOCABULARY_BYTES:-67108864}"
      export SEMANTICA_MAX_SHACL_TURTLE_BYTES="''${SEMANTICA_MAX_SHACL_TURTLE_BYTES:-33554432}"
      export SEMANTICA_MAX_SHACL_TRIPLES="''${SEMANTICA_MAX_SHACL_TRIPLES:-300000}"
      export SEMANTICA_MAX_SHACL_TIMEOUT="''${SEMANTICA_MAX_SHACL_TIMEOUT:-600}"
      export SEMANTICA_MAX_LINK_PREDICTION_NODES="''${SEMANTICA_MAX_LINK_PREDICTION_NODES:-40000}"
      export SEMANTICA_MAX_LINK_PREDICTION_EDGES="''${SEMANTICA_MAX_LINK_PREDICTION_EDGES:-100000}"
      unset SIGNALS_ENGINE_DIRECTORY || true
      exec uv run --extra signals semantica-signals
    '';
    cwd = config.devenv.root;
    after = [ "devenv:processes:semantica" ];
    restart.on = "on_failure";
    ready = {
      exec = "grpcurl -plaintext -max-time 2 127.0.0.1:${toString enginePort} zndx.engine.v1.Engine/Status";
      initial_delay = 1;
      period = 5;
      probe_timeout = 4;
      failure_threshold = 12;
      timeout = 90;
    };
  };

  enterShell = ''
    echo "semantica · http 0.0.0.0:${toString httpPort} · engine :${toString enginePort} · postgres :${toString pgPort} · signals-engine v0.2.0"
    echo "  warehouse: Kudu tier0 via Signals impala_fdw (Iceberg is the settle tier)"
    echo "  advertise: ''${SIGNALS_ADVERTISE_HOST:-tinybox.dev.vista.zndx.org}"
    echo "  lifecycle: devenv up -d | devenv processes down"
  '';
}
