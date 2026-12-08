#!/usr/bin/env python3
"""Lead Celluvia API direto: Meta Lead Ads -> AdCombo, sem intermediario pago.

Fluxo:
  Meta webhook POST /webhooks/meta-leads
    -> valida assinatura X-Hub-Signature-256 com META_APP_SECRET
    -> busca o lead no Graph API pelo leadgen_id (PAGE_ACCESS_TOKEN)
    -> normaliza nome/telefone/email
    -> checa duplicata na AdCombo (caminho sem /api/v2/)
    -> cria o pedido na AdCombo com mobile_app=1, sem ip
    -> salva leadgen_id, order_id e status no SQLite (idempotencia)

Celluvia / Turquia, fixo neste servico:
  offer_id 40968, country_code TR, price 1390, currency TRY
  ext_in_id = leadgen_id
  subacc_1 = campaign_id, subacc_2 = adset_id, subacc_3 = ad_id, subacc_4 = form_id

Somente biblioteca padrao do Python. Nenhuma chave fica neste arquivo.
A chave da AdCombo vem do conector custom.adcombo, via surrogate.
O token da pagina do Meta vem de variavel de ambiente, nunca em log.
"""
import hashlib
import hmac
import json
import os
import re
import sqlite3
import sys
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import url_with_surrogate_query_param

ADCOMBO_V2 = "https://api.adcombo.com/api/v2/order"
ADCOMBO_OLD = "https://api.adcombo.com/order"
GRAPH = "https://graph.facebook.com/v21.0"
ALLOWED = ["api.adcombo.com"]

OFFER_ID = "40968"
COUNTRY_CODE = "TR"
PRICE = "1390"
DB_PATH = os.environ.get("LEADS_DB", "leads.db")

# Tabela formulario -> oferta (uma oferta por formulario).
# form_id: (offer_id, country_code, price)
# Formulario desconhecido NAO cai em oferta nenhuma: o lead e
# registrado como unknown_form e nenhum pedido e criado, para
# nunca mandar um lead para a oferta errada.
OFFERS_BY_FORM = {
    "2200550427336923": ("40968", "TR", "1390"),  # Celluvia TR - Pedido
    "1475057750800030": ("40968", "TR", "1390"),  # Celluvia TR - Bugün sipariş verin - Kısa V3
    "1614504380482443": ("40158", "IT", "39"),  # CardioViva IT - Ordine
    "1638490044697207": ("40158", "IT", "39"),  # CardioViva IT - Ordina oggi - Breve V3
    "1506261681700311": ("40158", "IT", "39"),  # CardioViva IT - Ordine Diretto GCI V2 0712
      "259343492116692": ("40968", "TR", "1390"),  # Celluvia TR - QUALIFIED V1 (campanha 52504792530485)
      "1501376828576063": ("40968", "TR", "1390"),  # Celluvia TR - HIGH INTENT V2 (campanha 52504792568885)
}


def offer_for_form(form_id):
    return OFFERS_BY_FORM.get(str(form_id or ""))

PRIVACY_HTML = """<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8">
<title>Celluvia &amp; CardioViva - Gizlilik Politikasi / Privacy Policy</title></head><body>
<h1>Celluvia &amp; CardioViva - Gizlilik Politikasi</h1>
<p><b>Privacy Policy (English below).</b></p>
<h2>Toplanan veriler</h2>
<p>Celluvia ve CardioViva siparis formlari araciligiyla yalnizca ad, telefon
numarasi ve (e-posta verildiyse) e-posta adresi toplanir. Bu bilgiler,
siparisin islenmesi, telefonla onaylanmasi ve kapida odemeli teslimat icin
kullanilir.</p>
<h2>Veri paylasimi</h2>
<p>Veriler, siparisin islenmesi icin AdCombo siparis sistemi ve teslimat
ortaklariyla paylasilir. Verileriniz pazarlama amaciyla ucuncu taraflara
satilmaz.</p>
<h2>Saklama ve silme</h2>
<p>Veriler, siparis ve yasal yukumlulukler icin gerekli sure boyunca saklanir.
Verilerinizin silinmesini istemek icin lutfen
<a href="/data-deletion">veri silme sayfamizi</a> ziyaret edin.</p>
<h2>Privacy Policy (English)</h2>
<p>Through the Celluvia and CardioViva order forms we collect only your name,
phone number and (if provided) email address. This data is used to process
your order, confirm it by phone and deliver it with cash on delivery. Data is
shared only with the AdCombo order system and delivery partners to fulfil your
order, and is never sold to third parties for marketing. Data is kept only
as long as needed for the order and legal obligations. To request deletion
of your data, see our <a href="/data-deletion">data deletion page</a>.</p>
</body></html>"""

DELETION_HTML = """<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8">
<title>Celluvia &amp; CardioViva - Veri Silme / Data Deletion</title></head><body>
<h1>Celluvia &amp; CardioViva - Veri Silme Talebi</h1>
<p><b>Data deletion request (English below).</b></p>
<p>Verilerinizin silinmesini istiyorsaniz, adinizi ve telefon numaranizi
belirterek Celluvia / CardioViva destegine mesaj gonderin. Talebiniz
alindiktan sonra verileriniz 30 gun icinde sistemlerimizden silinir ve size
onay verilir.</p>
<p><b>English:</b> To request deletion of your data, send a message to
Celluvia / CardioViva support with your name and phone number. Your data
will be deleted from our systems within 30 days of receiving the request,
and we will confirm the deletion to you.</p>
</body></html>"""


THANKYOU_HTML = """<!DOCTYPE html><html lang="tr"><head><meta charset="utf-8">
<title>Celluvia - Tesekkurler!</title></head><body>
<h1>Tesekkurler! Siparis talebiniz alindi.</h1>
<p>Musteri hizmetlerimiz siparisinizi onaylamak icin sizi kisa sure icinde arayacak. Lutfen telefonunuzu acik tutun.</p>
<p><b>Celluvia serum — 1.390 TL, kapida odeme.</b></p>
<p><b>Thank you!</b> Our team will call you shortly to confirm your order. Cash on delivery — 1,390 TL.</p>
</body></html>"""


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS leads (
        leadgen_id TEXT PRIMARY KEY,
        name TEXT, phone TEXT, email TEXT,
        ad_id TEXT, adset_id TEXT, campaign_id TEXT, form_id TEXT,
        order_id TEXT, adcombo_status TEXT, raw TEXT, created_at TEXT
        )"""
    )
    return conn


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused, verify the endpoint")


def adcombo(path, params, method="GET", base=ADCOMBO_V2):
    key = os.environ.get("ADCOMBO_API_KEY", "")
    if key:
        # Hospedagem externa (Render etc.): chave vem de variavel de ambiente.
        url = base + path + "?" + urllib.parse.urlencode({"api_key": key})
    else:
        # Local (Muse): chave vem do conector custom.adcombo, via surrogate.
        url = url_with_surrogate_query_param(
            base + path, "custom.adcombo", allowed_hosts=ALLOWED
        )
    if params:
        sep = "&" if "?" in url else "?"
        url = url + sep + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as resp:
            body = resp.read().decode("utf-8", "replace")
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        return {"code": "error", "http_status": e.code,
                "error": e.read().decode("utf-8", "replace")}


def digits_only(phone):
    return re.sub(r"\D", "", phone or "")


def fetch_lead(leadgen_id):
    token = os.environ["META_PAGE_ACCESS_TOKEN"]
    url = (
        f"{GRAPH}/{leadgen_id}"
        "?fields=field_data,ad_id,adset_id,campaign_id,form_id,created_time"
        f"&access_token={urllib.parse.quote(token)}"
    )
    req = urllib.request.Request(url, method="GET")
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def list_form_leads(form_id):
    """Lista leads de um formulario no Graph (diagnostico/recuperacao).

    Usa o token da pagina ja configurado no servico. Somente leitura.
    """
    token = os.environ["META_PAGE_ACCESS_TOKEN"]
    url = (
        f"{GRAPH}/{form_id}/leads"
        "?fields=field_data,created_time,ad_id,adset_id,campaign_id"
        "&limit=50"
        f"&access_token={urllib.parse.quote(token)}"
    )
    req = urllib.request.Request(url, method="GET")
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def list_page_forms(page_id):
    """Lista os formularios de leads de uma pagina (diagnostico).

    Serve para descobrir a qual formulario um anuncio esta ligado quando o
    form_id nao esta no mapeamento. Somente leitura.
    """
    token = os.environ["META_PAGE_ACCESS_TOKEN"]
    url = (
        f"{GRAPH}/{page_id}/leadgen_forms"
        "?fields=name,status"
        "&limit=50"
        f"&access_token={urllib.parse.quote(token)}"
    )
    req = urllib.request.Request(url, method="GET")
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def record_lead(leadgen_id, name, phone, email, lead, order_id, status, raw):
    """Grava o lead no SQLite, inclusive duplicados e erros.

    Antes, duplicados retornavam antes de qualquer gravacao e sumiam sem
    rastro, e erros de busca/criacao tambem nao ficavam registrados. O banco
    continua em disco efemero no plano Free do Render, por isso todo
    resultado tambem vai para o stdout (logs do Render).
    """
    conn = db()
    conn.execute(
        """INSERT OR REPLACE INTO leads
        (leadgen_id, name, phone, email, ad_id, adset_id, campaign_id,
         form_id, order_id, adcombo_status, raw, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (leadgen_id, name, phone, email,
         str(lead.get("ad_id", "")), str(lead.get("adset_id", "")),
         str(lead.get("campaign_id", "")), str(lead.get("form_id", "")),
         order_id, status,
         raw if isinstance(raw, str) else json.dumps(raw),
         str(lead.get("created_time", ""))),
    )
    conn.commit()
    conn.close()


def process_lead(leadgen_id, lead=None):
    try:
        if lead is None:
            lead = fetch_lead(leadgen_id)
    except Exception as e:
        print(f"lead {leadgen_id}: erro ao buscar no Graph: {e}", flush=True)
        record_lead(leadgen_id, "", "", "", {}, "", "error_fetch",
                    {"error": str(e)})
        raise
    fields = {f["name"]: f["values"][0] for f in lead.get("field_data", [])}
    name = fields.get("full_name", "")
    phone = digits_only(fields.get("phone_number", ""))
    email = fields.get("email", "")
    if len(phone) < 6:
        print(f"lead {leadgen_id}: telefone invalido", flush=True)
        record_lead(leadgen_id, name, phone, email, lead, "", "error_phone",
                    {"error": "wrong_phone"})
        return {"code": "error", "error": "wrong_phone", "leadgen_id": leadgen_id}

    offer = offer_for_form(lead.get("form_id"))
    if offer is None:
        # Formulario sem mapeamento: quarentena, sem criar pedido.
        conn = db()
        conn.execute(
            """INSERT OR REPLACE INTO leads
            (leadgen_id, name, phone, email, ad_id, adset_id, campaign_id,
             form_id, order_id, adcombo_status, raw, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (leadgen_id, name, phone, email,
             str(lead.get("ad_id", "")), str(lead.get("adset_id", "")),
             str(lead.get("campaign_id", "")), str(lead.get("form_id", "")),
             "", "unknown_form",
             json.dumps({"error": "unknown_form",
                         "form_id": str(lead.get("form_id", ""))}),
             str(lead.get("created_time", ""))),
        )
        conn.commit()
        conn.close()
        return {"code": "error", "error": "unknown_form",
                "form_id": str(lead.get("form_id", "")), "leadgen_id": leadgen_id}
    offer_id, country_code, price = offer

    conn = db()
    row = conn.execute(
        "SELECT order_id FROM leads WHERE leadgen_id = ?", (leadgen_id,)
    ).fetchone()
    if row and row[0]:
        return {"code": "ok", "order_id": row[0], "already_processed": True}

    dup = adcombo(
        "/check_for_duplicate/",
        {"phone": phone, "offer_id": offer_id},
        method="POST", base=ADCOMBO_OLD,
    )
    if dup.get("is_duplicate"):
        print(f"lead {leadgen_id}: duplicado na oferta {offer_id}",
              flush=True)
        conn.close()
        record_lead(leadgen_id, name, phone, email, lead, "", "duplicate",
                    dup)
        return {"code": "ok", "is_duplicate": True, "leadgen_id": leadgen_id}

    params = {
        "offer_id": offer_id,
        "phone": phone,
        "country_code": country_code,
        "price": price,
        "mobile_app": "1",
        "ext_in_id": leadgen_id,
    }
    if name:
        params["name"] = name
    if email:
        params["email"] = email
    if lead.get("campaign_id"):
        params["subacc"] = str(lead["campaign_id"])
    if lead.get("adset_id"):
        params["subacc2"] = str(lead["adset_id"])
    if lead.get("ad_id"):
        params["subacc3"] = str(lead["ad_id"])
    if lead.get("form_id"):
        params["subacc4"] = str(lead["form_id"])

    result = adcombo("/create/", params, method="GET")
    order_id = str(result.get("order_id", "")) if result.get("code") == "ok" else ""
    print(f"lead {leadgen_id}: create -> {result.get('code')} order={order_id}",
          flush=True)
    conn.execute(
        """INSERT OR REPLACE INTO leads
        (leadgen_id, name, phone, email, ad_id, adset_id, campaign_id,
         form_id, order_id, adcombo_status, raw, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (leadgen_id, name, phone, email,
         str(lead.get("ad_id", "")), str(lead.get("adset_id", "")),
         str(lead.get("campaign_id", "")), str(lead.get("form_id", "")),
         order_id, result.get("code", ""), json.dumps(result),
         str(lead.get("created_time", ""))),
    )
    conn.commit()
    conn.close()
    return result


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _json(self, code, payload):
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _html(self, code, body):
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/privacy":
            return self._html(200, PRIVACY_HTML)
        if parsed.path == "/data-deletion":
            return self._html(200, DELETION_HTML)
        if parsed.path == "/tesekkurler":
            return self._html(200, THANKYOU_HTML)
        if parsed.path == "/health":
            return self._json(200, {"ok": True, "offer_id": OFFER_ID})
        if parsed.path == "/webhooks/meta-leads":
            qs = urllib.parse.parse_qs(parsed.query)
            if (qs.get("hub.mode", [""])[0] == "subscribe"
                    and qs.get("hub.verify_token", [""])[0]
                    == os.environ.get("META_VERIFY_TOKEN", "")):
                challenge = qs.get("hub.challenge", [""])[0]
                body = challenge.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            return self._json(403, {"error": "verify_token mismatch"})
        if parsed.path == "/leads":
            conn = db()
            rows = conn.execute(
                "SELECT leadgen_id, name, phone, order_id, adcombo_status, created_at"
                " FROM leads ORDER BY rowid DESC LIMIT 100"
            ).fetchall()
            conn.close()
            return self._json(200, {"leads": [dict(zip(
                ["leadgen_id", "name", "phone", "order_id", "status", "created_at"],
                r)) for r in rows]})
        if parsed.path == "/meta-leads":
            # Endpoint de diagnostico: lista leads de um formulario no Meta.
            # Protegido pela mesma chave do webhook (META_VERIFY_TOKEN).
            qs = urllib.parse.parse_qs(parsed.query)
            key = os.environ.get("META_VERIFY_TOKEN", "")
            if not key or qs.get("key", [""])[0] != key:
                return self._json(403, {"error": "forbidden"})
            form_id = qs.get("form_id", [""])[0]
            if not form_id:
                return self._json(400, {"error": "form_id required"})
            try:
                return self._json(200, list_form_leads(form_id))
            except Exception as e:
                return self._json(500, {"code": "error", "error": str(e)})
        if parsed.path == "/meta-forms":
            # Endpoint de diagnostico: lista os formularios da pagina.
            # Protegido pela mesma chave do webhook (META_VERIFY_TOKEN).
            qs = urllib.parse.parse_qs(parsed.query)
            key = os.environ.get("META_VERIFY_TOKEN", "")
            if not key or qs.get("key", [""])[0] != key:
                return self._json(403, {"error": "forbidden"})
            page_id = qs.get("page_id", ["1400981039775467"])[0]
            try:
                return self._json(200, list_page_forms(page_id))
            except Exception as e:
                return self._json(500, {"code": "error", "error": str(e)})
        return self._json(404, {"error": "not_found"})

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b""
        if parsed.path == "/webhooks/meta-leads":
            secret = os.environ.get("META_APP_SECRET", "")
            sig = self.headers.get("X-Hub-Signature-256", "")
            if secret:
                expected = "sha256=" + hmac.new(
                    secret.encode(), raw, hashlib.sha256).hexdigest()
                if not hmac.compare_digest(expected, sig):
                    return self._json(403, {"error": "bad_signature"})
            try:
                payload = json.loads(raw.decode("utf-8", "replace"))
            except Exception:
                return self._json(400, {"error": "bad_json"})
            results = []
            for entry in payload.get("entry", []):
                for change in entry.get("changes", []):
                    if change.get("field") == "leadgen":
                        leadgen_id = change["value"].get("leadgen_id")
                        if leadgen_id:
                            try:
                                results.append(process_lead(leadgen_id))
                            except Exception as e:
                                results.append({"leadgen_id": leadgen_id,
                                                "code": "error", "error": str(e)})
            # Responde rapido ao Meta; o processamento acima ja foi feito.
            # O resultado tambem vai para o stdout (logs do Render), para
            # nao depender do banco efemero.
            print(f"webhook: {len(results)} lead(s): {json.dumps(results)}",
                  flush=True)
            return self._json(200, {"received": True, "results": results})
        if parsed.path == "/leads/test":
            try:
                data = json.loads(raw.decode("utf-8", "replace"))
            except Exception:
                return self._json(400, {"error": "bad_json"})
            lead = {
                "field_data": [
                    {"name": "full_name", "values": [data.get("name", "Teste")]},
                    {"name": "phone_number", "values": [data.get("phone", "")]},
                    {"name": "email", "values": [data.get("email", "")]},
                ],
                "ad_id": data.get("ad_id", ""),
                "adset_id": data.get("adset_id", ""),
                "campaign_id": data.get("campaign_id", ""),
                "form_id": data.get("form_id", ""),
            }
            leadgen_id = data.get("leadgen_id") or f"test-{digits_only(data.get('phone',''))}"
            try:
                return self._json(200, process_lead(leadgen_id, lead))
            except Exception as e:
                return self._json(500, {"code": "error", "error": str(e)})
        return self._json(404, {"error": "not_found"})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
