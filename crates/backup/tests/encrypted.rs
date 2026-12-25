use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::Row,
    file::{
        decoding::{Inspection, RangeDecoder, SealedBlock, Unsealer},
        depot::{Encryption, Tenants},
        encrypted::{
            CipherKeys, DEFAULT_DOMAIN, Domains, EncryptedBlocks, Frame, Freshness, Sealed,
            VECTOR_BYTES, Vault,
        },
    },
    services::LogFile,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, executor::block_on};

const BLOCK: i64 = 128;

#[derive(Clone, Default)]
struct Sheet(Rc<RefCell<Vec<u8>>>);

impl LogFile for Sheet {
    fn name(&self) -> String {
        "sheet".into()
    }

    fn size(&self) -> i64 {
        self.0.borrow().len() as i64
    }

    fn append(&self, bytes: Bytes) -> Operation<()> {
        self.0.borrow_mut().extend_from_slice(&bytes);
        async { Ok(()) }.boxed_local()
    }

    fn finish(&self) -> Operation<()> {
        async { Ok(()) }.boxed_local()
    }
}

#[derive(Clone)]
struct Known(&'static [i64]);

impl Tenants for Known {
    fn check(&self, _: &[u8]) -> Operation<()> {
        async { Ok(()) }.boxed_local()
    }

    fn knows(&self, tenant: i64) -> Operation<Option<()>> {
        let known = self.0.contains(&tenant).then_some(());
        async move { Ok(known) }.boxed_local()
    }
}

#[derive(Clone, Default)]
struct Xor {
    asked: Rc<RefCell<Vec<i64>>>,
}

fn scrambled(domain: i64, payload: &[u8]) -> Vec<u8> {
    payload.iter().map(|byte| byte ^ domain as u8).collect()
}

impl Vault for Xor {
    type Key = i64;

    fn latest(&self, domain: i64) -> Operation<CipherKeys<i64>> {
        self.asked.borrow_mut().push(domain);
        async move {
            Ok(CipherKeys {
                text: domain,
                header: domain,
            })
        }
        .boxed_local()
    }

    fn freshness(&self, _: &i64) -> Freshness {
        Freshness::Fresh
    }

    fn domain(&self, key: &i64) -> i64 {
        *key
    }

    fn vector(&self) -> [u8; VECTOR_BYTES] {
        [0; VECTOR_BYTES]
    }

    fn frame(&self) -> Frame {
        Frame {
            options: Bytes::from_static(b"o"),
            header_bytes: 8,
        }
    }

    fn seal(
        &self,
        keys: &CipherKeys<i64>,
        _: &[u8; VECTOR_BYTES],
        payload: &[u8],
    ) -> Result<Sealed, Fault> {
        Ok(Sealed {
            header: Bytes::copy_from_slice(&keys.text.to_be_bytes()),
            payload: scrambled(keys.text, payload).into(),
        })
    }
}

impl Unsealer for Xor {
    fn domain(&self, sealed: &SealedBlock) -> Result<i64, Fault> {
        Ok(i64::from_be_bytes(
            sealed.header.as_ref().try_into().unwrap(),
        ))
    }

    fn unseal(&self, sealed: SealedBlock) -> Operation<Bytes> {
        let payload =
            Unsealer::domain(self, &sealed).map(|domain| scrambled(domain, &sealed.payload));
        async move { payload.map(Bytes::from) }.boxed_local()
    }
}

fn tenant_key(tenant: i64, name: &str) -> Bytes {
    [&tenant.to_be_bytes(), name.as_bytes()].concat().into()
}

fn row(key: Bytes, value: &'static str) -> Row {
    Row {
        key,
        value: Bytes::from_static(value.as_bytes()),
    }
}

fn domains(tenants: &'static [i64]) -> Domains<Known> {
    Domains {
        encryption: Encryption::DomainAware,
        tenants: Some(Known(tenants)),
    }
}

fn written(vault: &Xor, begin: Bytes, rows: &[Row], end: Bytes) -> Vec<u8> {
    let sheet = Sheet::default();
    let mut blocks = EncryptedBlocks::new(sheet.clone(), vault.clone(), domains(&[1, 2]), BLOCK);
    block_on(async {
        blocks.write_key(&begin).await?;
        for row in rows {
            blocks.write_row(&row.key, &row.value).await?;
        }
        blocks.write_key(&end).await?;
        blocks.finish().await
    })
    .unwrap();
    sheet.0.take()
}

fn read(vault: &Xor, block: &[u8], tenants: &'static [i64]) -> Result<Vec<Row>, ErrorCode> {
    let decoder = RangeDecoder {
        unsealer: vault,
        domains: &domains(tenants),
        inspection: Inspection::Verifying,
        lost: &|_| (),
    };
    block_on(decoder.decode(Bytes::copy_from_slice(block))).map_err(|failure| failure.fault.code)
}

fn decoded(vault: &Xor, block: &[u8], tenants: &'static [i64]) -> Vec<Row> {
    read(vault, block, tenants).unwrap()
}

#[test]
fn one_block_holds_its_frame_and_sealed_rows() {
    let vault = Xor::default();
    let file = written(
        &vault,
        tenant_key(1, "a"),
        &[row(tenant_key(1, "b"), "x")],
        tenant_key(1, "c"),
    );
    let plain = [
        &b"\0\0\0\x09\0\0\0\0\0\0\0\x01a"[..],
        b"\0\0\0\x09\0\0\0\0\0\0\0\x01b\0\0\0\x01x",
        b"\0\0\0\x09\0\0\0\0\0\0\0\x01c",
    ]
    .concat();
    let expected = [
        &1002_u32.to_le_bytes()[..],
        b"\0\0\0\x01o",
        &8_u32.to_le_bytes(),
        &1_i64.to_be_bytes(),
        &scrambled(1, &plain),
    ]
    .concat();
    assert_eq!(file, expected);
    assert_eq!(*vault.asked.borrow(), [1]);
}

#[test]
fn a_block_ends_where_the_next_tenant_begins() {
    let vault = Xor::default();
    let rows = [
        row(tenant_key(1, "b"), "x"),
        row(tenant_key(2, "a"), "y"),
        row(tenant_key(2, "b"), "z"),
    ];
    let file = written(&vault, tenant_key(1, ""), &rows, tenant_key(2, "c"));
    let (first, second) = file.split_at(BLOCK as usize);
    assert_eq!(
        decoded(&vault, first, &[1, 2]),
        [
            row(tenant_key(1, ""), ""),
            rows[0].clone(),
            row(tenant_key(2, ""), ""),
        ]
    );
    assert_eq!(
        decoded(&vault, second, &[1, 2]),
        [
            row(tenant_key(2, ""), ""),
            rows[1].clone(),
            rows[2].clone(),
            row(tenant_key(2, "c"), ""),
        ]
    );
    assert_eq!(*vault.asked.borrow(), [1, 2]);
}

#[test]
fn full_blocks_repeat_the_last_row() {
    let vault = Xor::default();
    let rows = ["b", "c", "d", "e"].map(|name| row(tenant_key(1, name), "0123456789"));
    let file = written(&vault, tenant_key(1, "a"), &rows, tenant_key(1, "f"));
    let restored: Vec<Row> = file
        .chunks(BLOCK as usize)
        .flat_map(|block| {
            let rows = decoded(&vault, block, &[1, 2]);
            rows[1..rows.len() - 1].to_vec()
        })
        .collect();
    assert_eq!(restored, rows);
}

#[test]
fn a_block_of_a_deleted_tenant_is_refused() {
    let vault = Xor::default();
    let rows = [row(tenant_key(1, "b"), "x")];
    let file = written(&vault, tenant_key(1, "a"), &rows, tenant_key(1, "d"));
    assert_eq!(read(&vault, &file, &[2]).err(), Some(ErrorCode(2131)));
}

#[test]
fn plain_rows_of_a_deleted_tenant_are_left_out() {
    let text = |text: &[u8]| [&(text.len() as u32).to_be_bytes(), text].concat();
    let block = [
        1001_u32.to_le_bytes().to_vec(),
        text(&tenant_key(1, "a")),
        text(&tenant_key(1, "b")),
        text(b"x"),
        text(&tenant_key(2, "c")),
        text(b"y"),
        text(&tenant_key(2, "d")),
    ]
    .concat();
    let lost: RefCell<Vec<i64>> = RefCell::default();
    let decoder = RangeDecoder {
        unsealer: &Xor::default(),
        domains: &Domains {
            encryption: Encryption::Off,
            tenants: Some(Known(&[2])),
        },
        inspection: Inspection::Verifying,
        lost: &|tenant| lost.borrow_mut().push(tenant),
    };
    let rows = block_on(decoder.decode(block.into())).unwrap();
    assert_eq!(
        rows,
        [
            row(tenant_key(1, "a"), ""),
            row(tenant_key(2, "c"), "y"),
            row(tenant_key(2, "d"), ""),
        ]
    );
    assert_eq!(lost.take(), [1]);
}

#[test]
fn a_range_from_an_unknown_prefix_uses_the_default_domain() {
    let vault = Xor::default();
    written(&vault, tenant_key(7, ""), &[], tenant_key(7, "z"));
    assert_eq!(*vault.asked.borrow(), [DEFAULT_DOMAIN]);
}
