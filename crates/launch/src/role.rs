#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Role {
    ChangeClusterKey,
    ConsistencyCheck,
    UrgentConsistencyCheck,
    CreateTemplateDatabase,
    FlowTest,
    Server,
    FlowProcess,
    GenerateChecksums,
    CheckIntegrity,
    DumpFile,
    MultipleTesters,
    NetworkTestClient,
    NetworkTestServer,
    Restore,
    SearchMutations,
    Simulation,
    SkipListTest,
    Test,
    VersionedMapTest,
    UnitTests,
}

const NAMES: [(&str, Role); 20] = [
    ("fdbd", Role::Server),
    ("simulation", Role::Simulation),
    ("test", Role::Test),
    ("multitest", Role::MultipleTesters),
    ("skiplisttest", Role::SkipListTest),
    ("search", Role::SearchMutations),
    ("dsltest", Role::FlowTest),
    ("versionedmaptest", Role::VersionedMapTest),
    ("createtemplatedb", Role::CreateTemplateDatabase),
    ("networktestclient", Role::NetworkTestClient),
    ("networktestserver", Role::NetworkTestServer),
    ("restore", Role::Restore),
    ("kvfileintegritycheck", Role::CheckIntegrity),
    ("kvfilegeneratesums", Role::GenerateChecksums),
    ("kvfiledump", Role::DumpFile),
    ("consistencycheck", Role::ConsistencyCheck),
    ("consistencycheckurgent", Role::UrgentConsistencyCheck),
    ("unittests", Role::UnitTests),
    ("flowprocess", Role::FlowProcess),
    ("changeclusterkey", Role::ChangeClusterKey),
];

impl Role {
    pub fn named(name: &str) -> Option<Self> {
        let found = NAMES.iter().find(|(known, _)| *known == name);
        found.map(|(_, role)| *role)
    }

    pub fn needs_cluster(self) -> bool {
        !matches!(
            self,
            Self::Simulation
                | Self::CreateTemplateDatabase
                | Self::CheckIntegrity
                | Self::GenerateChecksums
                | Self::DumpFile
                | Self::UnitTests
        )
    }

    pub fn checks_consistency(self) -> bool {
        matches!(self, Self::ConsistencyCheck | Self::UrgentConsistencyCheck)
    }
}
