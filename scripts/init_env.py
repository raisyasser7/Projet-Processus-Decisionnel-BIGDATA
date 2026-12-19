"""Crée .env avec des secrets aléatoires (ne remplace jamais un fichier existant)."""
import pathlib
import secrets
root = pathlib.Path(__file__).resolve().parent.parent
env = root / ".env"
if env.exists():
    print(".env existe déjà, inchangé")
else:
    lines = [l + secrets.token_hex(16) if l.endswith("=") else l
             for l in (root / ".env.example").read_text(encoding="utf-8").splitlines()]
    env.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(".env créé")
