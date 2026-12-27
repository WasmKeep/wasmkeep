"""The host checks signatures. Check the fields and the lifted answer here."""
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import host_stub
from wasmkeep import webhook


class Webhook(unittest.TestCase):
    def test_vectors(self):
        path = Path(__file__).resolve().parents[3] / "crates/wasmkeep-sdk/src/webhook/verify-vectors.txt"
        for line in path.read_text().splitlines()[1:]:
            name, form, raw, pairs, keys, _, seconds, result, ident, time = line.split("|")
            with self.subTest(name=name), patch.object(webhook, "_host") as host:
                if result == "ok":
                    host.verify.return_value = SimpleNamespace(id=ident or None, timestamp=int(time) if time else None)
                else:
                    reason = SimpleNamespace(name=result.upper().replace("-", "_"))
                    host.verify.side_effect = host_stub.Err(reason)
                header = None if form == "standard" else "x-sig"
                body = bytes.fromhex(raw)
                headers = [p.split(":", 1) for p in pairs.split(";") if p]
                secrets = keys.split(";")
                tolerance = int(seconds) if seconds else None
                try:
                    answer = webhook.verify(body, headers, secrets, form, header, tolerance)
                except webhook.WebhookError as exc:
                    self.assertEqual(exc.kind, result)
                else:
                    self.assertEqual(result, "ok")
                    self.assertEqual(answer, webhook.Verified(ident or None, int(time) if time else None))
                constructor = getattr(host, "Format_" + form.title())
                constructor.assert_called_once_with(*([header] if header else []))
                host.verify.assert_called_once_with(
                    body, [(k, v.encode()) for k, v in headers], secrets, constructor.return_value, tolerance
                )
