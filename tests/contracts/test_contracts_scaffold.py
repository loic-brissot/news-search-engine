import nse.contracts


def test_contracts_package_importable() -> None:
    assert nse.contracts.__name__ == "nse.contracts"
