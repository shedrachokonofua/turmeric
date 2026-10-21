{
  description = "Turmeric development shell";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          # Rust itself comes from rustup (rust-toolchain.toml); this shell
          # supplies the native toolchain and tools the workspace needs. NATS
          # and ClickHouse run only in the docker compose dev stack
          # (`task dev:up`), at the versions CI pins, never from nixpkgs.
          packages = with pkgs; [
            stdenv.cc
            pkg-config
            go-task
            kubernetes-helm
            go
            xcaddy
            kubectl
            bun
            nodejs_24
            git
          ];
        };
      });
    };
}
