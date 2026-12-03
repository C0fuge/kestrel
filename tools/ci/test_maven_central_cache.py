#!/usr/bin/env python3
"""Guard the hosted Maven cache settings without resolving artifacts or running Maven."""

from pathlib import Path
import unittest
import xml.etree.ElementTree as ET


NAMESPACE = "http://maven.apache.org/SETTINGS/1.0.0"
NS = {"s": NAMESPACE}
SETTINGS = Path(__file__).with_name("maven-central-cache.xml")


class MavenCentralCacheTest(unittest.TestCase):
    """Keep the shared cache additive, release-only and free of user configuration."""

    @classmethod
    def setUpClass(cls):
        """Parse the exact settings consumed by hosted CI."""
        cls.root = ET.parse(SETTINGS).getroot()

    def test_only_the_hosted_profile_is_active(self):
        """A single namespaced profile adds repositories without changing global settings."""
        self.assertEqual(f"{{{NAMESPACE}}}settings", self.root.tag)
        self.assertTrue(all(node.tag.startswith(f"{{{NAMESPACE}}}") for node in self.root.iter()))
        self.assertEqual(
            [f"{{{NAMESPACE}}}profiles", f"{{{NAMESPACE}}}activeProfiles"],
            [node.tag for node in self.root],
        )
        profiles = self.root.findall("s:profiles/s:profile", NS)
        self.assertEqual(1, len(profiles))
        self.assertEqual("hosted-central-cache", profiles[0].findtext("s:id", namespaces=NS))
        self.assertEqual(
            ["hosted-central-cache"],
            [node.text for node in self.root.findall("s:activeProfiles/s:activeProfile", NS)],
        )

    def test_dependencies_and_plugins_use_the_distinct_release_cache(self):
        """Both resolver paths retain Central's separate identity and reject snapshots."""
        profile = self.root.find("s:profiles/s:profile", NS)
        for path in ("s:repositories/s:repository", "s:pluginRepositories/s:pluginRepository"):
            with self.subTest(repository_path=path):
                repositories = profile.findall(path, NS)
                self.assertEqual(1, len(repositories))
                repository = repositories[0]
                self.assertEqual("google-maven-central", repository.findtext("s:id", namespaces=NS))
                self.assertEqual(
                    "https://maven-central.storage-download.googleapis.com/maven2/",
                    repository.findtext("s:url", namespaces=NS),
                )
                self.assertEqual("true", repository.findtext("s:releases/s:enabled", namespaces=NS))
                self.assertEqual("false", repository.findtext("s:snapshots/s:enabled", namespaces=NS))

    def test_no_mirror_credentials_or_user_state(self):
        """The task settings cannot replace repositories or supply machine-specific state."""
        forbidden = {
            "mirrors", "mirror", "mirrorOf", "servers", "server", "username", "password",
            "privateKey", "passphrase", "proxies", "proxy", "localRepository", "offline",
            "interactiveMode", "pluginGroups", "pluginGroup",
        }
        names = {node.tag.rsplit("}", 1)[-1] for node in self.root.iter()}
        self.assertFalse(names & forbidden)
        ids = [node.text for node in self.root.findall(".//s:id", NS)]
        self.assertNotIn("central", ids)
        self.assertNotIn("${", SETTINGS.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
