{
  pkgs,
  config,
  lib,
  ...
}:
{
  imports = [
    (
      _:
      let
        db_user = "nixus";
        db_pass = "postgres";
      in
      {
        services = {
          postgres = {
            enable = lib.mkDefault true;
            initialDatabases = lib.mkDefault [
              { name = "views"; }
            ];
            initdbArgs = [
              "--locale=C"
              "--encoding=UTF8"
              "--username=${db_user}"
            ];
            listen_addresses = "0.0.0.0";
            port = 5432;
          };
        };
        env = {
          DATABASE_URL = lib.mkDefault "postgres://${config.env.PGUSER}:${config.env.PGPASSWORD}@${lib.escapeURL config.env.DEVENV_RUNTIME}%2fpostgres/wdrr-scheduler";
          PGUSER = lib.mkDefault db_user;
          PGPASSWORD = lib.mkDefault db_pass;
          PGDATABASE = lib.mkDefault "wdrr-scheduler";
        };
      }
    )
  ];
  config = {
    languages.rust = {
      enable = true;
    };
    git-hooks.hooks = {
      rustfmt = {
        enable = true;
        files = "\.rs$";
      };
      clippy = {
        enable = true;
        settings = {
          denyWarnings = true;
          allFeatures = true;
        };
      };
    };

    packages = [
      pkgs.sqlx-cli
      pkgs.cargo-nextest
    ];
  };
}
