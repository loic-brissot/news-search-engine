import nse


def test_integration_suite_scaffold() -> None:
    assert isinstance(nse.__version__, str)
    assert len(nse.__version__) > 0
