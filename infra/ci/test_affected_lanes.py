import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from affected_lanes import (
    BOOT, COVERAGE, DATABASES, Graph, JAVA, LANES, SERVERS, STORE_MODULES,
    MICRONAUT_MODULES, MICRONAUT_ROOTS, MICRONAUT_VERSIONS, TESTSUITE, classify, read_pom, reduce_rows, row_model, select,
)

REPO = Path(__file__).resolve().parents[2]


class GraphFixtureTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.pom('.', 'root', '<modules><module>aggregator</module><module>dep</module><module>bom</module></modules>')
        self.pom('aggregator', 'different-artifact', '<modules><module>child</module></modules>')
        self.pom('aggregator/child', 'child', '<parent><artifactId>different-artifact</artifactId></parent>')
        self.pom('dep', 'dep')
        self.pom('bom', 'bom')

    def pom(self, directory, artifact, body='', namespace=True):
        path = self.root / directory / 'pom.xml'
        path.parent.mkdir(parents=True, exist_ok=True)
        ns = ' xmlns="http://maven.apache.org/POM/4.0.0"' if namespace else ''
        path.write_text(f'<project{ns}><artifactId>{artifact}</artifactId>{body}</project>')

    def child(self, body):
        self.pom('aggregator/child', 'child', body, namespace=False)
        return Graph(self.root)

    def test_parent_edge_uses_artifact_not_directory(self):
        self.assertEqual(Graph(self.root).closure(['aggregator/child']), {'aggregator/child', 'aggregator'})

    def test_profiles_default_explicit_and_property(self):
        graph = self.child('''<profiles>
          <profile><id>default</id><activation><activeByDefault>true</activeByDefault></activation>
            <dependencies><dependency><artifactId>dep</artifactId></dependency></dependencies></profile>
          <profile><id>explicit</id><dependencies><dependency><artifactId>bom</artifactId></dependency></dependencies></profile>
          <profile><id>property</id><activation><property><name>flag</name></property></activation>
            <dependencies><dependency><artifactId>different-artifact</artifactId></dependency></dependencies></profile>
          <profile><id>inactive</id><dependencies><dependency><artifactId>child</artifactId></dependency></dependencies></profile>
        </profiles>''')
        self.assertEqual(graph.edges('aggregator/child', set()), {'dep', 'aggregator'})
        self.assertEqual(graph.edges('aggregator/child', {'explicit'}), {'bom', 'aggregator'})
        self.assertEqual(graph.edges('aggregator/child', {'elsewhere'}), {'dep', 'aggregator'})

    def test_test_jar_optional_dependency_is_edge(self):
        graph = self.child('''<dependencies><dependency><artifactId>dep</artifactId>
          <scope>test</scope><type>test-jar</type><classifier>tests</classifier><optional>true</optional>
          </dependency></dependencies>''')
        self.assertEqual(graph.edges('aggregator/child', set()), {'dep'})
        self.assertEqual(graph.downstream({'dep'}), {'dep', 'aggregator/child'})

    def test_bom_import_only(self):
        graph = self.child('''<dependencyManagement><dependencies>
          <dependency><artifactId>bom</artifactId><scope>import</scope></dependency>
          <dependency><artifactId>dep</artifactId></dependency>
          </dependencies></dependencyManagement>''')
        self.assertEqual(graph.edges('aggregator/child', set()), {'bom'})

    def test_plugins_dependencies_extensions_and_no_plugin_management(self):
        graph = self.child('''<build><plugins><plugin><artifactId>bom</artifactId><dependencies>
          <dependency><artifactId>dep</artifactId></dependency></dependencies></plugin></plugins>
          <extensions><extension><artifactId>different-artifact</artifactId></extension></extensions>
          <pluginManagement><plugins><plugin><artifactId>child</artifactId></plugin></plugins></pluginManagement>
          </build>''')
        self.assertEqual(graph.edges('aggregator/child', set()), {'bom', 'dep', 'aggregator'})

    def test_profile_build_edges(self):
        graph = self.child('''<profiles><profile><id>build</id><build><plugins><plugin>
          <artifactId>dep</artifactId></plugin></plugins></build></profile></profiles>''')
        self.assertEqual(graph.edges('aggregator/child', set()), set())
        self.assertEqual(graph.edges('aggregator/child', {'build'}), {'dep'})

    def test_profile_modules_discovered(self):
        self.pom('dep', 'dep', '<profiles><profile><id>extra</id><modules><module>extra</module></modules></profile></profiles>')
        self.pom('dep/extra', 'extra')
        self.assertIn('dep/extra', Graph(self.root).poms)

    def test_unresolved_artifact_fails(self):
        self.pom('dep', '${artifact}')
        with self.assertRaisesRegex(ValueError, 'Unresolved reactor artifactId.*dep/pom.xml'):
            Graph(self.root)
        result = subprocess.run([sys.executable, str(REPO / 'infra/ci/affected_lanes.py'),
                                 '--repo-root', str(self.root), '--full'], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Unresolved reactor artifactId', result.stderr)

    def test_classification(self):
        graph = Graph(self.root)
        cases = [
            (['aggregator/child/src/X.java'], {'aggregator/child'}, set(), False, True, False),
            (['README.md', 'x.adoc', 'LICENSE', 'website/x.js'], set(), set(), False, False, True),
            (['.github/workflows/codeql.yml', 'scripts/x', 'infra/x', 'examples/x', 'src/main/javadoc/x',
              '.githooks/x', 'qodana.yaml', 'qodana.sarif.json', 'owasp-suppressions.xml',
              'spotbugs-include.xml', '.gitignore', '.dockerignore', 'NOTICE'], set(), set(), False, True, False),
            (['pom.xml', '.mvn/x', '.github/actions/x', '.github/workflows/ci.yml', 'infra/ci/affected_lanes.py'],
             set(), set(), True, True, False),
            (['infra/ci/parallel_tests.py'], set(), set(), True, True, False),
            (['unknown.txt'], set(), set(), True, True, False),
            ([], set(), set(), True, False, False),
            (['integrations/ratchet-spring-boot/consumer-tests/sql/pom.xml'], set(),
             {'spring_consumer', 'spring_native', 'spring_runtime', 'spring_micrometer'}, False, True, False),
            (['infra/ci/runtime-consumer-expected.json'], set(), {'spring_runtime'}, False, True, False),
        ]
        for paths, changed, triggers, global_change, code, web in cases:
            with self.subTest(paths=paths):
                actual = classify(graph, paths)
                self.assertEqual((actual[0], actual[1], bool(actual[2]), actual[3], actual[4]),
                                 (changed, triggers, global_change, code, web))

    def test_diagonal_and_two_groups(self):
        rows = reduce_rows('integration', LANES['integration'])
        self.assertEqual(rows, [{'server': server, 'database': DATABASES[i % 5]} for i, server in enumerate(SERVERS)])
        consumer = reduce_rows('spring_consumer', LANES['spring_consumer'])
        self.assertEqual(consumer, [dict(java=JAVA[i % 2], boot=BOOT[i % 2], store=store, provider='default')
                                    for i, store in enumerate(DATABASES)] +
                         [dict(java=java, boot=boot, store='postgresql', provider='eclipselink')
                          for java, boot in zip(JAVA, BOOT)] +
                         [dict(java=17, stage_java=21, boot='3.5.16', store='postgresql', provider='default')])
        for lane, full in LANES.items():
            reduced = reduce_rows(lane, full)
            self.assertTrue(all(row in full for row in reduced))
            for key in full[0]:
                self.assertEqual({r[key] for r in full}, {r[key] for r in reduced})
        for lane in ['quarkus_jvm', 'quarkus_jvm_v4', 'quarkus_native', 'spring_micrometer']:
            self.assertEqual(reduce_rows(lane, LANES[lane]), LANES[lane])


class RealRepoTest(unittest.TestCase):
    def output(self, *paths):
        return select(REPO, list(paths))[0]

    def rows(self, outputs, lane):
        return json.loads(outputs[lane])

    def counts(self, outputs, expected):
        for lane in LANES:
            with self.subTest(lane=lane):
                self.assertEqual(len(self.rows(outputs, lane)), expected.get(lane, 0))
                self.assertEqual(outputs['has_' + lane], str(bool(expected.get(lane, 0))).lower())
                self.assertTrue(all(r in LANES[lane] for r in self.rows(outputs, lane)))

    def reduced_all(self, outputs):
        self.counts(outputs, dict(integration=7, spring_consumer=8, spring_native=5,
                                 spring_runtime=2, spring_micrometer=3, quarkus_jvm=5, quarkus_jvm_v4=5,
                                 quarkus_native=3,
                                 micronaut_consumer=5, micronaut_native=5))
        self.assertEqual(outputs['has_showcase'], 'true')

    def test_full(self):
        outputs = select(REPO)[0]
        self.counts(outputs, dict(integration=35, spring_consumer=25, spring_native=10,
                                 spring_runtime=4, spring_micrometer=3, quarkus_jvm=5, quarkus_jvm_v4=5,
                                 quarkus_native=3,
                                 micronaut_consumer=10, micronaut_native=10))
        for key in ['code', 'web', 'has_showcase', 'has_mysql_read_committed', 'has_mariadb_integration']:
            self.assertEqual(outputs[key], 'true')
        for prefix in ['unit', 'ee11']:
            self.assertEqual(outputs[prefix + '_scope'], 'all')
            self.assertEqual(outputs[prefix + '_modules'], '')
        self.assertEqual(outputs['mode'], 'full')

    def test_store_its_cover_exactly_the_original_managed_reactor(self):
        graph = Graph(REPO)
        coverage = {"server": "wildfly-managed", "database": "mysql"}
        for paths in [None, ["README.md"], ["ratchet/pom.xml"],
                      *([module + "/pom.xml"] for module in STORE_MODULES.values())]:
            with self.subTest(paths=paths):
                plan = select(REPO, paths)[0]
                managed = self.rows(plan, "integration")
                expected = set()
                retained = set()
                for row in managed:
                    modules = graph.closure([TESTSUITE, COVERAGE], set(row.values()))
                    stores = {db for db, module in STORE_MODULES.items() if module in modules}
                    expected.update(stores)
                    if row == coverage:
                        retained.update(stores)
                self.assertCountEqual([*retained, *self.rows(plan, "store_its")], expected)

    def test_store_its_follow_coverage_row_and_sqlserver_profile(self):
        self.assertEqual(self.rows(select(REPO)[0], "store_its"), ["sqlserver"])
        self.assertEqual(self.rows(self.output("ratchet/pom.xml"), "store_its"), ["sqlserver"])
        self.assertEqual(self.rows(self.output(STORE_MODULES["mysql"] + "/pom.xml"), "store_its"), [])
        self.assertCountEqual(self.rows(self.output(STORE_MODULES["sqlserver"] + "/pom.xml"), "store_its"),
                              DATABASES)
        self.assertCountEqual(self.rows(self.output(STORE_MODULES["oracle"] + "/pom.xml"), "store_its"),
                              set(DATABASES) - {"sqlserver"})

    def test_core(self):
        outputs = self.output('ratchet/src/main/java/run/ratchet/Foo.java')
        self.reduced_all(outputs)
        # The MySQL store suite does not load the engine, so an engine-only change cannot change it.
        self.assertEqual(outputs['has_mysql_read_committed'], 'false')
        self.assertEqual(outputs['has_mariadb_integration'], 'true')
        self.assertEqual({r['server'] for r in self.rows(outputs, 'integration')}, set(SERVERS))
        self.assertEqual({r['database'] for r in self.rows(outputs, 'integration')}, set(DATABASES))
        self.assertTrue(outputs['unit_scope'] == 'all' or 'ratchet' in outputs['unit_modules'].split(','))

    def test_mysql(self):
        outputs = self.output('stores/ratchet-store-mysql/src/main/java/Foo.java')
        self.counts(outputs, dict(integration=7, quarkus_jvm=1, quarkus_jvm_v4=1,
                                 spring_consumer=2, spring_native=2, micronaut_consumer=2,
                                 micronaut_native=2))
        self.assertEqual(self.rows(outputs, 'integration'), [{'server': server, 'database': 'mysql'} for server in SERVERS])
        self.assertEqual(self.rows(outputs, 'quarkus_jvm'), [{'db': 'mysql', 'profile': 'db-mysql'}])
        self.assertEqual(self.rows(outputs, 'quarkus_jvm_v4'),
                         [{'db': 'mysql', 'profile': 'quarkus4,db-mysql'}])
        self.assertEqual(self.rows(outputs, 'spring_consumer'),
                         [dict(java=java, boot=boot, store='mysql', provider='default') for java, boot in zip(JAVA, BOOT)])
        self.assertEqual(self.rows(outputs, 'spring_native'), [dict(boot=boot, store='mysql') for boot in BOOT])
        self.assertEqual(outputs['has_showcase'], 'false')
        self.assertEqual(outputs['has_mysql_read_committed'], 'true')
        modules = outputs['unit_modules'].split(',')
        self.assertIn(STORE_MODULES['mysql'], modules)
        self.assertIn('integrations/ratchet-spring-boot/ratchet-spring-boot-autoconfigure-jpa', modules)
        self.assertNotIn('ratchet', modules)
        self.assertNotIn(STORE_MODULES['postgresql'], modules)

    def test_shared_sql(self):
        outputs = self.output('stores/ratchet-store-sql/src/main/java/Foo.java')
        sql = set(DATABASES) - {'mongodb'}
        for lane, field in [('integration', 'database'), ('spring_consumer', 'store'),
                            ('spring_native', 'store'), ('micronaut_consumer', 'store'),
                            ('micronaut_native', 'store')]:
            self.assertEqual({row[field] for row in self.rows(outputs, lane)}, sql, lane)
        self.assertEqual({row['server'] for row in self.rows(outputs, 'integration')}, set(SERVERS))
        self.assertEqual({row['db'] for row in self.rows(outputs, 'quarkus_jvm')},
                         {'mysql', 'postgres', 'oracle', 'sqlserver'})
        self.assertEqual({row['db'] for row in self.rows(outputs, 'quarkus_jvm_v4')},
                         {'mysql', 'postgres', 'oracle', 'sqlserver'})
        self.assertEqual([row['db'] for row in self.rows(outputs, 'quarkus_native')], ['sql'])
        self.assertEqual(outputs['has_mysql_read_committed'], 'true')
        self.assertEqual(outputs['has_showcase'], 'true')
        modules = set(outputs['unit_modules'].split(','))
        self.assertTrue({STORE_MODULES[db] for db in sql} <= modules)
        self.assertNotIn(STORE_MODULES['mongodb'], modules)

    def test_mysql_read_committed_dependencies(self):
        graph = Graph(REPO)
        closure = graph.closure([STORE_MODULES['mysql']])
        for module in ['testing/ratchet-tck/store', 'stores/ratchet-store-core']:
            with self.subTest(module=module):
                self.assertIn(module, closure)
                outputs = self.output(module + '/src/main/java/Foo.java')
                self.assertEqual(outputs['has_mysql_read_committed'], 'true')
        outputs = self.output('stores/ratchet-store-postgresql/src/main/java/Foo.java')
        self.assertEqual(outputs['has_mysql_read_committed'], 'false')

    def test_mongodb(self):
        outputs = self.output('stores/ratchet-store-mongodb/src/main/java/Foo.java')
        self.assertEqual(self.rows(outputs, 'integration'), [{'server': server, 'database': 'mongodb'} for server in SERVERS])
        self.assertEqual(outputs['has_mysql_read_committed'], 'false')
        self.assertEqual(outputs['has_spring_runtime'], 'true')
        self.assertEqual([row['db'] for row in self.rows(outputs, 'quarkus_native')],
                         ['mongodb', 'mongodb-quarkus4'])

    def test_quarkus_mongodb(self):
        outputs = self.output('integrations/ratchet-quarkus/mongodb/src/main/java/Foo.java')
        self.counts(outputs, dict(quarkus_jvm=1, quarkus_jvm_v4=1, quarkus_native=2))
        self.assertEqual(self.rows(outputs, 'quarkus_jvm'), [LANES['quarkus_jvm'][-1]])
        self.assertEqual(self.rows(outputs, 'quarkus_jvm_v4'),
                         [{'db': 'mongodb', 'profile': 'quarkus4,db-mongo'}])
        self.assertEqual([row['profile'] for row in self.rows(outputs, 'quarkus_native')],
                         ['db-mongo,native-mongo', 'quarkus4,db-mongo,native-mongo'])
        self.assertEqual(outputs['has_showcase'], 'false')

    def test_quarkus4_jvm_runner_change(self):
        outputs = self.output('infra/ci/verify_quarkus4_jvm.py')
        self.counts(outputs, dict(quarkus_jvm_v4=5))

    def test_quarkus4_lambda_processor_test_change_selects_postgresql_core_deployment(self):
        outputs = self.output('integrations/ratchet-quarkus/core-deployment/src/test/quarkus-4/'
                              'run/ratchet/quarkus/deployment/RatchetNativeLambdaProcessorTest.java')
        row = {'db': 'postgres', 'profile': 'quarkus4,db-postgres'}
        self.assertIn(row, self.rows(outputs, 'quarkus_jvm_v4'))
        roots, profiles, _ = row_model('quarkus_jvm_v4', row)
        graph = Graph(REPO)
        module = 'integrations/ratchet-quarkus/v4/core-deployment'
        self.assertIn(module, graph.active_modules(profiles))
        self.assertIn(module, graph.closure(roots, profiles))

    def test_quarkus4_variant_pom(self):
        outputs = self.output('integrations/ratchet-quarkus/v4/mongodb/pom.xml')
        self.counts(outputs, dict(quarkus_jvm=0, quarkus_jvm_v4=1, quarkus_native=1))
        self.assertEqual(self.rows(outputs, 'quarkus_native')[0]['db'], 'mongodb-quarkus4')
        self.assertEqual(outputs['unit_scope'], 'none')

    def test_quarkus_distribution_profiles(self):
        graph = Graph(REPO)
        v3 = 'integrations/ratchet-quarkus/mongodb'
        v4 = 'integrations/ratchet-quarkus/v4/mongodb'
        self.assertIn(v3, graph.active_modules(set()))
        self.assertNotIn(v4, graph.active_modules(set()))
        self.assertNotIn(v3, graph.active_modules({'quarkus4'}))
        self.assertIn(v4, graph.active_modules({'quarkus4'}))
        self.assertTrue({v3, v4} <= graph.active_modules({'quarkus4-distribution'}))

    def test_quarkus4_native_report_check_change(self):
        outputs = self.output('infra/ci/verify_quarkus4_native_mongo.py')
        self.counts(outputs, dict(quarkus_native=1))
        self.assertEqual(self.rows(outputs, 'quarkus_native'), [
            dict(db='mongodb-quarkus4', cache='mongo-v4',
                 profile='quarkus4,db-mongo,native-mongo', mandrel='mandrel-25.0.4.1-Final'),
        ])

    def test_consumer_path(self):
        outputs = self.output('integrations/ratchet-spring-boot/consumer-tests/sql/pom.xml')
        self.counts(outputs, dict(spring_consumer=8, spring_native=5, spring_runtime=2, spring_micrometer=3))
        self.assertEqual(outputs['unit_scope'], 'none')
        self.assertEqual(outputs['ee11_scope'], 'none')
        self.assertEqual(outputs['has_showcase'], 'false')

    def test_micronaut_full_cells(self):
        outputs = select(REPO)[0]
        self.assertEqual(self.rows(outputs, 'micronaut_consumer'),
                         [dict(lane=lane, java=java, store=store)
                          for lane, java in [('mn4', 17), ('mn5', 25)]
                          for store in ['postgresql', 'mysql', 'oracle', 'sqlserver', 'mongodb']])
        self.assertEqual(self.rows(outputs, 'micronaut_native'),
                         [dict(lane=lane, store=store) for lane in ['mn4', 'mn5']
                          for store in ['postgresql', 'mysql', 'oracle', 'sqlserver', 'mongodb']])

    def test_micronaut_modules_and_consumer_path(self):
        paths = [module + '/src/main/java/Foo.java' for module in MICRONAUT_MODULES]
        paths.append('integrations/ratchet-micronaut/consumer-tests/sql/pom.xml')
        for path in paths:
            with self.subTest(path=path):
                outputs = self.output(path)
                self.counts(outputs, dict(micronaut_consumer=5, micronaut_native=5))
                self.assertEqual(outputs['has_showcase'], 'false')
        outputs = self.output(paths[-1])
        self.assertEqual(outputs['unit_scope'], 'none')
        self.assertEqual(outputs['ee11_scope'], 'none')

    def test_micronaut_store_ownership(self):
        for store in DATABASES:
            outputs = self.output(STORE_MODULES[store] + '/pom.xml')
            for lane in ['micronaut_consumer', 'micronaut_native']:
                rows = self.rows(outputs, lane)
                self.assertEqual(len(rows), 2)
                self.assertEqual({r['store'] for r in rows}, {store})
                for row in rows:
                    roots, profiles, owned = row_model(lane, row)
                    self.assertEqual(roots, MICRONAUT_ROOTS + [STORE_MODULES[store]])
                    self.assertEqual(profiles, {'github'})
                    self.assertEqual(owned, {store})

    def test_micronaut_reduction_dimensions_and_pairs(self):
        for lane in ['micronaut_consumer', 'micronaut_native']:
            for stores in [DATABASES, ['mysql'], ['oracle', 'mongodb']]:
                original = [r for r in LANES[lane] if r['store'] in stores]
                reduced = reduce_rows(lane, original)
                self.assertTrue(all(r in original for r in reduced))
                for key in original[0]:
                    self.assertEqual({r[key] for r in reduced}, {r[key] for r in original})
                if lane == 'micronaut_consumer':
                    self.assertEqual({(r['lane'], r['java']) for r in reduced},
                                     set(MICRONAUT_VERSIONS))

    def test_testsuite_and_coverage(self):
        for path, mariadb in [('testing/ratchet-testsuite/src/test/java/Foo.java', 'true'),
                              ('testing/ratchet-coverage/pom.xml', 'false')]:
            with self.subTest(path=path):
                outputs = self.output(path)
                self.counts(outputs, dict(integration=7))
                self.assertEqual(outputs['has_mariadb_integration'], mariadb)

    def test_docs_and_no_lane(self):
        for paths, code, web in [(['README.md', 'website/docs/x.md'], 'false', 'true'),
                                 (['.github/workflows/codeql.yml'], 'true', 'false')]:
            outputs = self.output(*paths)
            self.counts(outputs, {})
            self.assertEqual(outputs['has_showcase'], 'false')
            self.assertEqual(outputs['has_mysql_read_committed'], 'false')
            self.assertEqual(outputs['has_mariadb_integration'], 'false')
            self.assertEqual(outputs['code'], code)
            self.assertEqual(outputs['web'], web)
            for prefix in ['unit', 'ee11']:
                self.assertEqual(outputs[prefix + '_scope'], 'none')
                self.assertEqual(outputs[prefix + '_modules'], '')

    def test_global_and_empty(self):
        for paths in [['.github/workflows/ci.yml'], ['foo.txt'], []]:
            with self.subTest(paths=paths):
                outputs = self.output(*paths)
                self.reduced_all(outputs)
                self.assertEqual(outputs['has_mysql_read_committed'], 'true')
                self.assertEqual(outputs['unit_scope'], 'all')
                self.assertEqual(outputs['ee11_scope'], 'all')

    def test_runtime_guard(self):
        outputs = self.output('infra/ci/check_runtime_consumer_reports.py')
        self.counts(outputs, dict(spring_runtime=2))
        self.assertEqual(outputs['has_mysql_read_committed'], 'false')
        self.assertEqual(outputs['unit_scope'], 'none')
        self.assertEqual(outputs['has_showcase'], 'false')

    def test_consumer_jar_check(self):
        for path in ('infra/ci/run-consumer-build.sh', 'infra/ci/CheckJarManifests.java'):
            with self.subTest(path=path):
                outputs = self.output(path)
                self.counts(outputs, dict(spring_native=5, spring_micrometer=3, micronaut_native=5))
                self.assertEqual(outputs['has_mysql_read_committed'], 'false')
                self.assertEqual(outputs['unit_scope'], 'none')
                self.assertEqual(outputs['ee11_scope'], 'none')
                self.assertEqual(outputs['has_showcase'], 'false')
                self.assertEqual(self.rows(outputs, 'store_its'), [])

    def test_shared_maven_cache_keys_include_the_version_inventory_and_model_warmers(self):
        keys = {}
        workflows = REPO / '.github/workflows'
        for workflow in workflows.glob('*.yml'):
            for number, line in enumerate(workflow.read_text().splitlines(), 1):
                setting = line.strip()
                if setting.startswith(('key: m2-shared-', 'M2_SHARED_KEY: m2-shared-')):
                    keys[f'{workflow.name}:{number}'] = setting.split(': ', 1)[1]
        self.assertTrue(keys)
        self.assertEqual(len(set(keys.values())), 1, keys)
        key = next(iter(keys.values()))
        for path in ("**/pom.xml", "infra/ci/affected_lanes.py", "infra/ci/warm_spring_models.py",
                     "infra/ci/warm_micronaut_models.py"):
            self.assertIn(f"'{path}'", key)

    def test_published_compatibility_cache_matches_staged_jars(self):
        module = REPO / "testing/ratchet-version-compatibility"
        pom = read_pom(module / "pom.xml")
        version = pom.findtext("properties/ratchet.compatibility.baseline")
        execution = pom.find(".//execution[id='stage-published-compatibility-baseline']")
        self.assertIsNotNone(execution)
        paths = []
        for item in execution.findall("configuration/artifactItems/artifactItem"):
            self.assertEqual(item.findtext("version"), "${ratchet.compatibility.baseline}")
            group = item.findtext("groupId").replace(".", "/")
            artifact = item.findtext("artifactId")
            self.assertEqual(item.findtext("type", "jar"), "jar")
            self.assertIsNone(item.find("classifier"))
            paths.append(f"{group}/{artifact}/{version}/{artifact}-{version}.jar")
        manifest = []
        for line in (module / "published.sha256").read_text().splitlines():
            digest, path = line.split()
            self.assertRegex(digest, r"^[0-9a-f]{64}$")
            manifest.append(path)
        self.assertTrue(paths, "The compatibility fixture must stage published JARs")
        self.assertCountEqual(paths, manifest)

    def test_license_gate_verifies_compatibility_baseline_before_install(self):
        workflow = (REPO / ".github/workflows/ci.yml").read_text()
        job = re.search(r"(?ms)^  license-gate:\n.*?(?=^  [\w-]+:|\Z)", workflow)
        self.assertIsNotNone(job)
        order = re.search(
            r"(?ms)^      - uses: actions/cache/restore@\S+\n"
            r".*?^      - uses: \./\.github/actions/compatibility-baseline\n"
            r"(?P<baseline_options>.*?)(?=^      - )"
            r".*?^      - name: Install reactor\b",
            job.group(),
        )
        self.assertIsNotNone(order)
        self.assertNotRegex(order.group("baseline_options"), r"(?m)^        if:")

    def test_store_ignore_invariants(self):
        pom = read_pom(REPO / 'integrations/ratchet-spring-boot/ratchet-spring-boot-autoconfigure-jpa/pom.xml')
        deps = {d.findtext('artifactId'): d for d in pom.findall('dependencies/dependency')}
        for db in ['mysql', 'postgresql', 'oracle', 'sqlserver']:
            self.assertEqual(deps['ratchet-store-' + db].findtext('optional'), 'true',
                             'store-ignore requires SQL autoconfigure store dependencies to be optional')
        pom = read_pom(REPO / TESTSUITE / 'pom.xml')
        mongo = next(d for d in pom.findall('dependencies/dependency') if d.findtext('artifactId') == 'ratchet-store-mongodb')
        self.assertEqual(mongo.findtext('scope'), 'provided',
                         'store-ignore requires the testsuite base Mongo dependency to be provided')
        graph = Graph(REPO)
        required = set(STORE_MODULES.values()) | {COVERAGE}
        for lane, rows in {**LANES, 'showcase': [{}]}.items():
            for row in rows:
                required.update(row_model(lane, row)[0])
        self.assertTrue(required <= set(graph.poms), 'Every lane root, trigger and store must be in the reactor')

    def test_cache_warm_verifies_compatibility_baseline_on_shared_cache_miss(self):
        workflow = (REPO / ".github/workflows/ci.yml").read_text()
        job = re.search(r"(?ms)^  cache-warm:\n.*?(?=^  [\w-]+:|\Z)", workflow)
        self.assertIsNotNone(job)
        steps = job.group()
        self.assertIn("if: github.event_name == 'push' && github.ref == 'refs/heads/main'", steps)
        restore = re.search(r"(?m)^      - uses: actions/cache/restore@\S+\n        id: m2$", steps)
        self.assertIsNotNone(restore)
        baseline = re.search(
            r"(?m)^      - uses: \./\.github/actions/compatibility-baseline\n"
            r"        if: steps\.m2\.outputs\.cache-hit != 'true'$",
            steps,
        )
        self.assertIsNotNone(baseline)
        self.assertLess(restore.end(), baseline.start())
        self.assertLess(baseline.end(), steps.index("\n        run: scripts/build-javadoc.sh"))

    def test_spotbugs_restores_compatibility_baseline_before_reactor(self):
        workflow = (REPO / ".github/workflows/ci.yml").read_text()
        job = re.search(r"(?ms)^  spotbugs:\n.*?(?=^  [\w-]+:|\Z)", workflow)
        self.assertIsNotNone(job)
        steps = job.group()
        restore = steps.index("\n      - uses: actions/cache/restore@")
        baseline = re.search(
            r"(?m)^      - uses: \./\.github/actions/compatibility-baseline\n(?! {8}\S)",
            steps,
        )
        self.assertIsNotNone(baseline)
        build = steps.index("\n        run: mvn -B -ntp -DskipTests clean test-compile spotbugs:check")
        self.assertLess(restore, baseline.start())
        self.assertLess(baseline.end(), build)
        self.assertNotIn("actions/cache/save@", steps)

    def test_workflow_output_keys(self):
        keys = set(select(REPO)[0]) | {'required_jobs', 'unit_groups', 'ee11_groups'}
        refs = set(re.findall(r'needs\.changes\.outputs\.(\w+)', (REPO / '.github/workflows/ci.yml').read_text()))
        outputs = keys | {'m2_shared_key'}
        self.assertTrue(refs <= outputs, refs - outputs)
        mapped = set(re.findall(r'steps\.select\.outputs\.(\w+)', (REPO / '.github/workflows/ci.yml').read_text()))
        # The workflow consumes matrices and a single list of job IDs.
        internal = {key for key in keys if key.startswith('has_')} | {'web', 'mode'}
        self.assertEqual(mapped, keys - internal)

    def test_cli_output_append_and_summary(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            changed = root / 'changed.txt'
            changed.write_text('\n stores/ratchet-store-mysql/pom.xml\n\n')
            output = root / 'output'
            summary = root / 'summary'
            output.write_text('previous=value\n')
            env = dict(os.environ, GITHUB_OUTPUT=str(output), GITHUB_STEP_SUMMARY=str(summary))
            result = subprocess.run([sys.executable, str(REPO / 'infra/ci/affected_lanes.py'),
                                     '--changed-files', str(changed)], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, '')
            lines = output.read_text().splitlines()
            self.assertEqual(lines[0], 'previous=value')
            self.assertEqual(dict(line.split('=', 1) for line in lines[1:]), self.output('stores/ratchet-store-mysql/pom.xml'))
            self.assertIn('stores/ratchet-store-mysql', summary.read_text())
            self.assertIn('mariadb_integration: true', summary.read_text())
            self.assertIn('integration: 7 rows; databases/stores: mysql', summary.read_text())


if __name__ == '__main__':
    unittest.main()
