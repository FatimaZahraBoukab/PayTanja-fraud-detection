"""Pseudonymisation des numéros de carte : HMAC-SHA256 avec une clé secrète (variable PSEUDO_KEY)."""
import hashlib
import hmac
import os
import sys

_CLE = os.environ.get("PSEUDO_KEY", "")


def pseudonymiser(carte_id):
    """Identifiant stable, non réversible sans la clé. Sans clé : identifiant inchangé (mode test)."""
    if not _CLE:
        return carte_id
    return "P" + hmac.new(_CLE.encode(), carte_id.encode(), hashlib.sha256).hexdigest()[:16]


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--retrouver":      # ré-identification par le détenteur de la clé
        for i in range(1, 501):
            c = f"C{i:04d}"
            if pseudonymiser(c) == sys.argv[2]:
                print(sys.argv[2], "=", c)
                break
        else:
            print(sys.argv[2], "= introuvable")
    else:
        for c in sys.argv[1:]:
            print(c, "->", pseudonymiser(c))
