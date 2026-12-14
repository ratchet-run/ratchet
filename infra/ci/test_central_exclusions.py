"""Check that Central omits precisely the reactor modules that skip deployment."""

from pathlib import Path
import unittest

from affected_lanes import Graph, read_pom
from central_bundle import JARS, POMS


class CentralExclusionsTest(unittest.TestCase):
    def test_excludes_all_and_only_non_deployed_modules(self):
        repo = Path(__file__).resolve().parents[2]
        root = read_pom(repo / "pom.xml")
        modules = [root, *Graph(repo).poms.values()]
        skipped = {
            pom.findtext("artifactId")
            for pom in modules
            if pom.findtext("properties/maven.deploy.skip", "").strip() == "true"
        }
        exclusions = root.findall(
            "profiles/profile[id='central']/build/plugins/"
            "plugin[artifactId='central-publishing-maven-plugin']/"
            "configuration/excludeArtifacts/excludeArtifact"
        )
        self.assertCountEqual([entry.text.strip() for entry in exclusions], skipped)

    def test_release_is_local_until_checked_and_all_modules_are_accounted_for(self):
        repo = Path(__file__).resolve().parents[2]
        graph = Graph(repo)
        config = graph.root.find(
            "profiles/profile[id='central']/build/plugins/"
            "plugin[artifactId='central-publishing-maven-plugin']/configuration"
        )
        self.assertEqual(config.findtext("skipUpload"), "true")
        actual = {
            pom.findtext("artifactId"): pom.findtext("packaging", "jar")
            for pom in [graph.root, *graph.poms.values()]
            if pom.findtext("properties/maven.deploy.skip") != "true"
        }
        self.assertEqual(actual, dict.fromkeys(POMS, "pom") | dict.fromkeys(JARS, "jar"))
