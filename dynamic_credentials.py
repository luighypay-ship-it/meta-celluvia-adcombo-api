"""Compatibilidade para hospedagem (ex.: Render).

No ambiente local, o app.py importa `dynamic_credentials` de um caminho
do Muse para resolver a chave da AdCombo quando ADCOMBO_API_KEY nao
esta definida. Nesse modulo nao existe na hospedagem, entao este arquivo
fornece a mesma funcao com um erro claro: configure ADCOMBO_API_KEY como
variavel de ambiente no Render.
"""


def url_with_surrogate_query_param(url, connector, allowed_hosts=None):
    raise RuntimeError(
        "dynamic_credentials indisponivel nesta hospedagem; "
        "configure ADCOMBO_API_KEY como variavel de ambiente"
    )
