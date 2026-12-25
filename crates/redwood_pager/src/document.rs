use crustacean_runtime::fault::Fault;

const DOCUMENT_ALIGNMENT: usize = 8;
const PREFIX: usize = 8;
const LINK: usize = 4;
const TABLE_ALIGNMENT: usize = 4;
const SLOTS_BEFORE_FIELDS: usize = 2;
const ROOT_SLOTS: [u16; 3] = [6, 8, 4];

fn aligned(length: usize, alignment: usize) -> usize {
    length.next_multiple_of(alignment)
}

fn field<const N: usize>(bytes: &[u8], at: usize) -> Result<[u8; N], Fault> {
    let field = bytes.get(at..).and_then(|rest| rest.first_chunk());
    field
        .copied()
        .ok_or_else(|| Fault::violated("a document holds its fields"))
}

fn link(bytes: &[u8], at: usize) -> Result<usize, Fault> {
    field(bytes, at).map(|distance| at + u32::from_le_bytes(distance) as usize)
}

#[derive(Clone, Copy)]
pub struct Table<'a> {
    document: &'a [u8],
    start: usize,
}

impl<'a> Table<'a> {
    pub fn identifier(document: &'a [u8]) -> Result<u32, Fault> {
        field(document, LINK).map(u32::from_le_bytes)
    }

    pub fn root(document: &'a [u8]) -> Result<Self, Fault> {
        let root = Self {
            document,
            start: link(document, 0)?,
        };
        root.table(0)?
            .ok_or_else(|| Fault::violated("a document has a main table"))
    }

    pub fn number<const N: usize>(&self, place: usize) -> Result<[u8; N], Fault> {
        self.locate(place)?
            .map_or(Ok([0; N]), |at| field(self.document, at))
    }

    pub fn table(&self, place: usize) -> Result<Option<Self>, Fault> {
        let start = self.locate(place)?.map(|at| link(self.document, at));
        Ok(start.transpose()?.map(|start| Self {
            document: self.document,
            start,
        }))
    }

    pub fn text(&self, place: usize) -> Result<&'a [u8], Fault> {
        self.locate(place)?.map_or(Ok(&[]), |at| {
            let start = link(self.document, at)?;
            let length = u32::from_le_bytes(field(self.document, start)?) as usize;
            self.document
                .get(start + LINK..start + LINK + length)
                .ok_or_else(|| Fault::violated("a document holds its texts"))
        })
    }

    fn locate(&self, place: usize) -> Result<Option<usize>, Fault> {
        let distance = i32::from_le_bytes(field(self.document, self.start)?);
        let slots = usize::try_from(self.start as i64 - i64::from(distance))
            .map_err(|_| Fault::violated("slots lie inside the document"))?;
        let slot = |index: usize| {
            field(self.document, slots + index * size_of::<u16>())
                .map(|slot| usize::from(u16::from_le_bytes(slot)))
        };
        let index = place + SLOTS_BEFORE_FIELDS;
        let offset = match index < slot(0)? / size_of::<u16>() {
            true => slot(index)?,
            false => 0,
        };
        Ok((offset >= LINK).then_some(self.start + offset))
    }
}

pub struct Form {
    pub slots: &'static [u16],
    pub alignment: usize,
}

impl Form {
    fn slot_bytes(&self) -> usize {
        size_of_val(self.slots)
    }

    fn size(&self) -> usize {
        usize::from(self.slots[1])
    }
}

const ROOT: Form = Form {
    slots: &ROOT_SLOTS,
    alignment: TABLE_ALIGNMENT,
};

#[derive(Clone, Copy)]
pub struct Block(usize);

#[derive(Default)]
pub struct Plan {
    length: usize,
}

impl Plan {
    pub fn text(&mut self, length: usize) -> Block {
        self.length = aligned(self.length + length + LINK, LINK);
        Block(self.length)
    }

    pub fn table(&mut self, form: &Form) -> Block {
        self.length = aligned(self.length + form.size() - LINK, form.alignment) + LINK;
        Block(self.length)
    }

    pub fn draft<'a>(
        mut self,
        room: &'a mut [u8],
        identifier: u32,
        main: Block,
        forms: [&'static Form; 2],
    ) -> Draft<'a> {
        let root = self.table(&ROOT);
        let forms = [&ROOT, forms[0], forms[1]];
        let first_slots = root.0 + forms.iter().map(|form| form.slot_bytes()).sum::<usize>();
        let length = aligned(first_slots + PREFIX, DOCUMENT_ALIGNMENT);
        room[..length].fill(0);
        let mut draft = Draft {
            room,
            length,
            first_slots,
            forms,
        };
        draft.write_slots();
        draft.put(length, (length - root.0) as u32);
        draft.put(length - LINK, identifier);
        draft.open(root, &ROOT);
        draft.point(root, &ROOT, 0, main);
        draft
    }
}

pub struct Draft<'a> {
    room: &'a mut [u8],
    length: usize,
    first_slots: usize,
    forms: [&'static Form; 3],
}

impl Draft<'_> {
    pub fn length(&self) -> usize {
        self.length
    }

    pub fn open(&mut self, table: Block, form: &Form) {
        let distance = self.slots_of(form) as i64 - table.0 as i64;
        self.write(table.0, &(distance as i32).to_le_bytes());
    }

    pub fn number<const N: usize>(
        &mut self,
        table: Block,
        form: &Form,
        place: usize,
        bytes: [u8; N],
    ) {
        self.write(table.0 - self.offset(form, place), &bytes);
    }

    pub fn point(&mut self, table: Block, form: &Form, place: usize, target: Block) {
        let from = table.0 - self.offset(form, place);
        self.put(from, (from - target.0) as u32);
    }

    pub fn text(&mut self, block: Block, text: &[u8]) {
        self.put(block.0, text.len() as u32);
        self.write(block.0 - LINK, text);
    }

    fn offset(&self, form: &Form, place: usize) -> usize {
        usize::from(form.slots[place + SLOTS_BEFORE_FIELDS])
    }

    fn slots_of(&self, wanted: &Form) -> usize {
        let before: usize = self
            .forms
            .iter()
            .take_while(|form| form.slots != wanted.slots)
            .map(|form| form.slot_bytes())
            .sum();
        self.first_slots - before
    }

    fn write_slots(&mut self) {
        let slots: Vec<u8> = self
            .forms
            .iter()
            .flat_map(|form| form.slots)
            .flat_map(|slot| slot.to_le_bytes())
            .collect();
        self.write(self.first_slots, &slots);
    }

    fn put(&mut self, from_end: usize, number: u32) {
        self.write(from_end, &number.to_le_bytes());
    }

    fn write(&mut self, from_end: usize, bytes: &[u8]) {
        let at = self.length - from_end;
        self.room[at..at + bytes.len()].copy_from_slice(bytes);
    }
}
