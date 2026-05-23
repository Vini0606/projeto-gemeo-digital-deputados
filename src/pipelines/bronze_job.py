from ingestors.camara_ import CamaraIngestor


def main():

    camara_ingestor = CamaraIngestor()

    # Agora o pipeline apenas define O QUE quer, e não COMO chamar
    config_vhl = {
        "proposicoes": {"limit": 50, "siglaTipo": "PL"},
        "votacoes": {"dataInicio": "2026-01-01"},
        "deputados": {"limit": 513},
    }

    camara_ingestor.sync_all(config=config_vhl)
    print("✨ Ecossistema Legislativo Bronze sincronizado com sucesso!")


if __name__ == "__main__":
    main()
