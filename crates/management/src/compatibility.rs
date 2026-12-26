use std::fmt::{self, Display};

use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Tenancy {
    #[default]
    Disabled,
    Optional,
    Required,
}

impl Tenancy {
    pub fn from_code(code: i32) -> Self {
        match code {
            1 => Self::Optional,
            2 => Self::Required,
            _ => Self::Disabled,
        }
    }

    pub fn may_become(self, host: &impl Host, next: Self) -> bool {
        let described = |event: Event| {
            event
                .detail(c"OldTenantMode", self.to_string())
                .detail(c"NewTenantMode", next.to_string())
        };
        host.report(described(Event::new(Severity::Debug, c"TenantModes")));
        let is_allowed = self == Self::Required || next != Self::Required;
        if !is_allowed {
            let kind = c"InvalidTenantConfiguration";
            host.report(described(Event::new(Severity::Alarm, kind)));
        }
        is_allowed
    }
}

impl Display for Tenancy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Disabled => "disabled",
            Self::Optional => "optional_experimental",
            Self::Required => "required_experimental",
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Encryption {
    #[default]
    Disabled,
    DomainAware,
    ClusterAware,
}

impl Encryption {
    pub fn from_code(code: i32) -> Self {
        match code {
            1 => Self::DomainAware,
            2 => Self::ClusterAware,
            _ => Self::Disabled,
        }
    }

    pub fn suits(self, host: &impl Host, tenancy: Tenancy) -> bool {
        let described = |event: Event| {
            event
                .detail(c"EncryptMode", self.to_string())
                .detail(c"TenantMode", tenancy.to_string())
        };
        host.report(described(Event::new(
            Severity::Debug,
            c"EncryptAndTenantModes",
        )));
        let is_allowed = self != Self::DomainAware || tenancy == Tenancy::Required;
        if !is_allowed {
            let kind = c"InvalidEncryptAndTenantConfiguration";
            host.report(described(Event::new(Severity::Alarm, kind)));
        }
        is_allowed
    }
}

impl Display for Encryption {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Disabled => "disabled",
            Self::DomainAware => "domain_aware",
            Self::ClusterAware => "cluster_aware",
        })
    }
}
