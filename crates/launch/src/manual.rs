const OPTIONS: &str = include_str!("manual/options.txt");
const SECURITY: &str = include_str!("manual/security.txt");
const INFORMATION: &str = include_str!("manual/information.txt");
const DEVELOPER: &str = include_str!("manual/developer.txt");
const ROLES: &str = include_str!("manual/roles.txt");
const SIZES: &str = include_str!("manual/sizes.txt");
const BUILD_FLAGS: &str = "  --build-flags  Print build information and exit.\n";
const DEVELOPER_HELP: &str = "@--dev-help\nDisplay developer-specific help and exit.\n";
const ENTRY: char = '@';
const LINUX_ONLY: &str = "linux ";
const INDENT: &str = "                ";
const WIDTH: usize = 80;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Everyone,
    Developers,
}

#[derive(Clone, Copy, Debug)]
pub struct Release<'a> {
    pub package: &'a str,
    pub version: &'a str,
    pub cluster_file: &'a str,
}

fn wrapped(description: &str) -> String {
    let mut lines = Vec::<String>::new();
    description.split_ascii_whitespace().for_each(|word| {
        let open = lines
            .last_mut()
            .filter(|line| line.len() + word.len() < WIDTH);
        match open {
            Some(line) => {
                line.push(' ');
                line.push_str(word);
            }
            None => lines.push(format!("{INDENT} {word}")),
        }
    });
    lines.iter().map(|line| format!("{line}\n")).collect()
}

fn explained(entries: &str) -> String {
    let entries = entries.split(ENTRY).filter_map(|entry| {
        let (option, description) = entry.split_once('\n')?;
        let option = match option.strip_prefix(LINUX_ONLY) {
            Some(option) => cfg!(target_os = "linux").then_some(option),
            None => Some(option),
        }?;
        Some(format!("  {option}\n{}", wrapped(description)))
    });
    entries.collect()
}

pub fn usage(release: &Release<'_>, program: &str, audience: Audience) -> String {
    let Release {
        package,
        version,
        cluster_file,
    } = release;
    let options = explained(&OPTIONS.replace("{cluster_file}", cluster_file));
    let information = explained(INFORMATION);
    let rest = match audience {
        Audience::Everyone => explained(DEVELOPER_HELP),
        Audience::Developers => format!("{BUILD_FLAGS}{}{ROLES}", explained(DEVELOPER)),
    };
    format!(
        "FoundationDB {package} (v{version})\nUsage: {program} -p ADDRESS [OPTIONS]\n\n\
         {options}{SECURITY}{information}{rest}{SIZES}"
    )
}

pub fn teaser(program: &str) -> String {
    format!("Try `{program} --help' for more information.\n")
}
