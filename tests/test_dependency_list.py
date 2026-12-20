from waldur_site_agent.common import utils


def test_each_package_is_reported_once():
    keys = [(dep["package"], dep["version"]) for dep in utils.DEPENDENCIES]

    assert len(keys) == len(set(keys))
    assert ("waldur-api-client", utils.version("waldur-api-client")) in keys
