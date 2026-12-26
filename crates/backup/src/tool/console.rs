use crustacean_runtime::fault::Fault;

pub trait Console {
    fn say(&self, line: &str);
    fn complain(&self, line: &str);
    fn reason(&self, fault: Fault) -> String;
}
