use std::cell::Cell;

use crustacean_backup::database::{Privilege, Transaction, persevere};
use crustacean_core::{error::ErrorCode, tuple::printable};
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Site},
};
use crustacean_tenancy::{
    book::{Book, Local},
    creation::IdPrefix,
    deed::{Candour, Deed},
    kind::{REGISTRATION, TenantMode, kind_of, registered},
    registration::{ClusterKind, Registration, RegistrationEntry},
    stored::storable,
};
use crustacean_wire::uid::Uid;

use crate::{
    cluster_registration::{ClusterName, ordinary_keys},
    office::{Side, Territory},
    tenant::Global,
};

const FOUNDING: Site = Site {
    component: "CreateMetacluster",
    number: 1,
};
const DISSOLVING: Site = Site {
    component: "DecommissionMetacluster",
    number: 1,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum ModeCheck {
    Omitted,
    Required,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Charter {
    pub name: ClusterName,
    pub prefix: IdPrefix,
    pub mode_check: ModeCheck,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Founded,
    Refused(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Effort {
    First,
    Repeated,
}

async fn vacant<X: Deed>(transaction: X) -> Result<(), Fault> {
    let tenants = Book::<_, Local>::of(&transaction).entries(1);
    let contents = transaction.defer_rows(&ordinary_keys()?, 1);
    let not_empty = Fault::genuine(ErrorCode::CLUSTER_NOT_EMPTY);
    tenants.await?.is_empty().then_some(()).ok_or(not_empty)?;
    let contents = contents().await?.every();
    contents.is_empty().then_some(()).ok_or(not_empty)
}

fn occupied(known: &Registration) -> Verdict {
    let kind = match known.kind {
        ClusterKind::Data => "data cluster",
        ClusterKind::Standalone | ClusterKind::Management => "metacluster",
    };
    let name = printable(&known.name);
    Verdict::Refused(format!(
        "cluster is already registered as a {kind} named `{name}'"
    ))
}

pub async fn found<O: Territory>(office: O, charter: Charter) -> Result<Verdict, Fault> {
    let name = charter.name.into_bytes();
    let transaction = office.begin(Side::Management);
    let (crew, id) = (Crew::default(), Cell::<Option<Uid>>::new(None));
    persevere(&transaction, &[Privilege::SystemKeys], async |transaction| {
        crew.dismiss();
        let known = crew.launch(registering(transaction.clone()));
        let emptiness = crew.launch(vacant(transaction.clone()));
        let mode = match charter.mode_check {
            ModeCheck::Required => Some(crew.launch(TenantMode::configured(transaction.clone()))),
            ModeCheck::Omitted => None,
        };
        match known.await? {
            Some(known) if id.get() == Some(known.metacluster_id) => Ok(Verdict::Founded),
            Some(known) => Ok(occupied(&known)),
            None => {
                emptiness.await?;
                let mode = match mode {
                    Some(mode) => mode.await?,
                    None => TenantMode::Disabled,
                };
                match mode {
                    TenantMode::Disabled => {
                        let id = drawn(&office, &id);
                        let registration = Registration::of_management(name.clone(), id);
                        let registration = RegistrationEntry::from(registration);
                        transaction.set(REGISTRATION, &storable(&registration))?;
                        charter.prefix.write(transaction)?;
                        let candour = Candour::at(office.host(), FOUNDING);
                        transaction.commit_with(candour).await?;
                        office.host().report(
                            Event::info(c"CreatedMetacluster")
                                .detail(c"Name", &name)
                                .detail(c"Prefix", charter.prefix.number()),
                        );
                        Ok(Verdict::Founded)
                    }
                    mode => Ok(Verdict::Refused(format!(
                        "cluster is configured with tenant mode `{}' when tenants should be disabled",
                        mode.name()
                    ))),
                }
            }
        }
    })
    .await
}

async fn registering<X: Deed>(transaction: X) -> Result<Option<Registration>, Fault> {
    registered(&transaction).await
}

fn drawn(office: &impl Territory, id: &Cell<Option<Uid>>) -> Uid {
    let drawn = id.get().unwrap_or_else(|| office.unique_id());
    id.set(Some(drawn));
    drawn
}

pub async fn dissolve<O: Territory>(office: O) -> Result<(), Fault> {
    let transaction = office.begin(Side::Management);
    let effort = Cell::new(Effort::First);
    persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| match (kind_of(transaction).await?, effort.get()) {
            (ClusterKind::Management, _) => {
                Book::<_, Global>::of(transaction).forget_history()?;
                vacant(transaction.clone()).await?;
                transaction.erase(REGISTRATION)?;
                effort.set(Effort::Repeated);
                let candour = Candour::at(office.host(), DISSOLVING);
                transaction.commit_with(candour).await
            }
            (_, Effort::First) => Err(Fault::genuine(ErrorCode::INVALID_METACLUSTER_OPERATION)),
            (_, Effort::Repeated) => Ok(()),
        },
    )
    .await
}
