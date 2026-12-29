use quick_xml::{
    Reader,
    escape::{resolve_predefined_entity, unescape},
    events::{BytesStart, Event},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Element {
    pub name: String,
    pub text: String,
    pub children: Vec<Element>,
}

enum Step {
    Open(Element),
    Whole(Element),
    Close,
    Text(String),
    Nothing,
    End,
}

impl Step {
    fn from_event(event: Event<'_>) -> Result<Self, Malformed> {
        Ok(match event {
            Event::Start(start) => Self::Open(Element::opened(&start)),
            Event::Empty(start) => Self::Whole(Element::opened(&start)),
            Event::End(_) => Self::Close,
            Event::Text(text) => Self::Text(text.into_inner().into_owned()),
            Event::GeneralRef(name) => {
                let name = name.into_inner();
                let known = resolve_predefined_entity(&name).map(str::to_owned);
                let resolved = known.map_or_else(
                    || unescape(&format!("&{name};")).map(|text| text.into_owned()),
                    Ok,
                );
                Self::Text(resolved.map_err(|_| Malformed)?)
            }
            Event::CData(_)
            | Event::Comment(_)
            | Event::Decl(_)
            | Event::PI(_)
            | Event::DocType(_) => Self::Nothing,
            Event::Eof => Self::End,
        })
    }
}

impl Element {
    fn opened(start: &BytesStart<'_>) -> Self {
        Self {
            name: start.name().as_ref().to_owned(),
            ..Self::default()
        }
    }

    pub fn parse(text: &[u8]) -> Result<Self, Malformed> {
        let text = std::str::from_utf8(text).map_err(|_| Malformed)?;
        let mut reader = Reader::from_str(text);
        let mut open = vec![Self::default()];
        let mut step = Step::Nothing;
        while !matches!(step, Step::End) {
            step = Step::from_event(reader.read_event().map_err(|_| Malformed)?)?;
            step = open.last_mut().ok_or(Malformed)?.take(step);
            step = match step {
                Step::Open(element) => {
                    open.push(element);
                    Step::Nothing
                }
                Step::Close => {
                    let closed = open.pop().ok_or(Malformed)?;
                    let parent = open.last_mut().ok_or(Malformed)?;
                    parent.children.push(closed);
                    Step::Nothing
                }
                step => step,
            };
        }
        let [document] = <[Self; 1]>::try_from(open).map_err(|_| Malformed)?;
        document.children.into_iter().next().ok_or(Malformed)
    }

    fn take(&mut self, step: Step) -> Step {
        match step {
            Step::Text(text) if self.children.is_empty() => {
                self.text.push_str(&text);
                Step::Nothing
            }
            Step::Whole(element) => {
                self.children.push(element);
                Step::Nothing
            }
            step => step,
        }
    }

    pub fn named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Self> {
        self.children.iter().filter(move |child| child.name == name)
    }

    pub fn first(&self, name: &str) -> Option<&Self> {
        self.children.iter().find(|child| child.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entities_and_nesting_are_read() {
        let text = b"<?xml version=\"1.0\"?>\n<List>\n <Key>a&amp;b&#39;c</Key><None/>\n</List>\n";
        let list = Element::parse(text).expect("it is well formed");
        assert_eq!(list.name, "List");
        assert_eq!(list.first("Key").expect("a key").text, "a&b'c");
        assert_eq!(list.first("None").expect("an empty one").text, "");
        assert_eq!(list.named("Key").count(), 1);
    }

    #[test]
    fn broken_documents_are_refused() {
        [&b""[..], b"<a><b></a>", b"<a>", b"plain", b"\xff"]
            .into_iter()
            .for_each(|text| assert_eq!(Element::parse(text), Err(Malformed), "{text:?}"));
    }
}
