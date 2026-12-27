{
   description = "BWT (Binary Web Token): JWT Alternative with Flatbuffers & ML-DSA-44 signing";

   inputs = {
      nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";
   };

   outputs = { self, nixpkgs }:
      let
         inherit (nixpkgs) lib;

         name = "trio-bwt";
         version = "0.1.0";

         # Placeholder: run `nix flake check` once and paste in the hash that
         # Nix reports. Repeat whenever the dependencies in go.mod change.
         vendorHash = "sha256-1lmmhnPLJjP+s+2EEOPDiOLgu3y4oHKYYNjAWc5/1AQ=";

         systems = [
            "x86_64-linux"
            "aarch64-linux"
         ];
         forAllSystems = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

         # Only Go sources, so editing the README or justfile triggers no rebuild.
         # Add go:embed assets and testdata here if you use them.
         src = lib.fileset.toSource {
            root = ./.;
            fileset = lib.fileset.fileFilter (
               file: file.hasExt "go"
                  || file.hasExt "fbs"
                  || file.name == "go.mod"
                  || file.name == "go.sum"
            ) ./.;
         };

      in {
         checks = forAllSystems (pkgs:
            let
               check = suffix: tags: pkgs.buildGo127Module {
                  pname = "${name}-${suffix}";
                  inherit version src vendorHash tags;
                  env.CGO_ENABLED = 0;

                  # The generated code isn't in git, so create it before compiling.
                  nativeBuildInputs = with pkgs; [
                     mockgen
                     flatbuffers
                  ];
                  preBuild = ''
                     go generate ./...
                  '';

                  # Not needed while downloading the dependencies.
                  overrideModAttrs = _: { preBuild = ""; };
               };
            in {
               unit = check "unit" [ ];
               integration = check "integration" [ "integration" ];
            }
         );

         devShells = forAllSystems (pkgs: {
            # mkShell also provides a C compiler, which `go test -race` needs.
            default = pkgs.mkShell {
               packages = with pkgs; [
                  go_1_27
                  gopls
                  delve
                  golangci-lint
                  govulncheck
                  mockgen
                  flatbuffers # flatc, the schema compiler
               ];

               shellHook = ''
                  echo -e "Inside nix Shell (status: $IN_NIX_SHELL)"
                  go version
                  gopls version
                  golangci-lint version
                  flatc --version
                  go generate ./...
               '';

               # Fortify requires optimisation, which breaks delve's cgo debug builds.
               hardeningDisable = [ "fortify" ];
            };
         });
      };
}
