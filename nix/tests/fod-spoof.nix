# An input-addressed derivation that sets what Nix sets for a fixed-output
# one; it must not reach the hub's TCP server that fod.nix fetches from.
{ bash, hubIp }:
derivation {
  name = "tt-fod-spoof";
  system = "x86_64-linux";
  builder = builtins.storePath bash + "/bin/bash";
  NIX_OUTPUT_CHECKED = "1";
  args = [
    "-c"
    ''
      if (exec 3<>/dev/tcp/${hubIp}/8765) 2>/dev/null; then
        echo "an input-addressed build reached the hub" >&2
        exit 1
      fi
      echo spoof-no-net > $out
    ''
  ];
}
