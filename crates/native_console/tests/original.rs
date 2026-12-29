use std::{
    env, fs,
    io::Write,
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Console {
    Original,
    Native,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Shown {
    code: Option<i32>,
    said: String,
    complained: String,
}

struct Town {
    folder: PathBuf,
    server: Child,
}

fn program(name: &str) -> String {
    env::var(name).unwrap()
}

impl Console {
    fn path(self) -> String {
        match self {
            Self::Original => program("CRUSTACEAN_REFERENCE_CONSOLE"),
            Self::Native => env!("CARGO_BIN_EXE_fdbcli").to_owned(),
        }
    }
}

fn masked(text: &[u8]) -> String {
    let text = String::from_utf8_lossy(text);
    let words = text.split_inclusive([' ', '\n', '(', ')', '`', '\'']);
    let is_varying = |word: &str| {
        let bare = word.trim_end_matches([' ', '\n', '(', ')', '`', '\'']);
        let is_version = bare.len() >= 5 && bare.bytes().all(|byte| byte.is_ascii_digit());
        let is_id = bare.len() == 32 && bare.bytes().all(|byte| byte.is_ascii_hexdigit());
        is_version || is_id
    };
    let masked = words.map(|word| match is_varying(word) {
        true => "#",
        false => word,
    });
    let text: String = masked.collect();
    let hidden = |line: &str| match line.starts_with("Committed (") {
        true => "Committed\n".to_owned(),
        false => line.to_owned(),
    };
    let text: String = text.split_inclusive('\n').map(hidden).collect();
    text.replace("\nWARNING: Long delay (Ctrl-C to interrupt)\n", "")
}

impl Town {
    fn found() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        drop(listener);
        let name = address.replace(['.', ':'], "-");
        let folder = env::temp_dir().join(format!("crustacean-console-{name}"));
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("fdb.cluster"), format!("town:hall@{address}\n")).unwrap();
        let server = Command::new(program("CRUSTACEAN_REFERENCE_SERVER"))
            .current_dir(&folder)
            .args(["-p", &address, "-C", "fdb.cluster", "-d", "data", "-L", "."])
            .args(["--knob_min_available_space_ratio", "0.0001"])
            .args(["--knob_min_available_space", "1000000"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let town = Self { folder, server };
        let created = town.ask(Console::Original, "configure new single memory");
        assert!(created.said.contains("Database created"), "{created:?}");
        town
    }

    fn start(&self, console: Console) -> Command {
        let mut command = Command::new(console.path());
        command
            .current_dir(&self.folder)
            .args(["-C", "fdb.cluster"]);
        command
    }

    fn shown(
        Output {
            status,
            stdout,
            stderr,
        }: Output,
    ) -> Shown {
        Shown {
            code: status.code(),
            said: masked(&stdout),
            complained: masked(&stderr),
        }
    }

    fn ask(&self, console: Console, commands: &str) -> Shown {
        let mut command = self.start(console);
        let command = command.args(["--timeout", "60", "--exec", commands]);
        Self::shown(command.output().unwrap())
    }

    fn converse(&self, console: Console, typed: &str) -> Shown {
        let mut talking = self
            .start(console)
            .arg("--no-status")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = talking.stdin.take().unwrap();
        input.write_all(typed.as_bytes()).unwrap();
        drop(input);
        Self::shown(talking.wait_with_output().unwrap())
    }

    fn agree(&self, commands: &str) {
        let original = self.ask(Console::Original, commands);
        let native = self.ask(Console::Native, commands);
        assert_eq!(native, original, "{commands}");
    }

    fn agree_after(&self, prepared: &str, commands: &str) {
        self.ask(Console::Original, prepared);
        let original = self.ask(Console::Original, commands);
        self.ask(Console::Original, prepared);
        let native = self.ask(Console::Native, commands);
        assert_eq!(native, original, "{commands}");
    }
}

impl Drop for Town {
    fn drop(&mut self) {
        self.server.kill().unwrap_or_default();
        self.server.wait().map(drop).unwrap_or_default();
        fs::remove_dir_all(&self.folder).unwrap_or_default();
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_consoles_show_the_same() {
    let town = Town::found();
    let commands = [
        "help",
        "help options",
        "help configure",
        "nonsense",
        "get \"a",
        "getversion",
        "writemode on; set a 1; get a; clear a; get a",
        "writemode on; begin; set b 1; set c 2; getrange b d; commit; clearrange b d",
        "writemode on; begin; set \\xff/x 1; get a; rollback",
        "set a 1",
        "option on nonsense",
        "option on READ_SYSTEM_KEYS; getrange \\xff/conf/ \\xff/conf0 100",
        "getrangekeys \\xff\\xff/management/ \\xff\\xff/management0",
        "getrangekeys \\xff\\xff/configuration/ \\xff\\xff/configuration0",
        "get \\xff\\xff/connection_string",
        "getrange a \\xff\\xff/management0",
        "status minimal",
        "configure",
        "configure nonsense",
        "configure triple",
        "coordinators",
        "coordinators nonsense",
        "exclude",
        "exclude 1.2.3.4:4500",
        "include all",
        "setclass",
        "kill",
        "maintenance on here 100; maintenance; maintenance off",
        "datadistribution off; datadistribution on",
        "consistencycheck off; consistencycheck; consistencycheck on",
        "profile client set 0.5 100MiB; profile client get; profile client set default default",
        "throttle on tag slow 10 1h; throttle off all",
        "rangeconfig show includeDefault",
        "versionepoch",
        "advanceversion 1",
        "getlocation a",
        "getall a",
        "checkall",
        "hotrange",
        "tssq list",
        "idempotencyids status",
        "getknob max_metric_size",
        "getknob a b c d",
        "lock a",
    ];
    commands.iter().for_each(|commands| town.agree(commands));
    let suspended = "consistencycheck off";
    town.agree_after(suspended, "consistencycheck; consistencycheck on");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_consoles_change_and_see_the_same_knobs() {
    let town = Town::found();
    let turn = "begin; setknob max_metric_size 1000; setknob test_double 0.5 here; commit change";
    town.agree(turn);
    town.agree("getknob max_metric_size; getknob test_double; getknob test_double here");
    town.agree("begin; setknob nonsense 1; commit change");
    town.agree("begin; setknob max_metric_size x; commit change");
    let native = "begin; setknob max_metric_size 2000; commit change";
    let turned = town.ask(Console::Native, native);
    assert!(turned.said.contains("Committed"), "{turned:?}");
    let seen = town.ask(Console::Original, "getknob max_metric_size");
    assert!(
        seen.said.contains("`max_metric_size' is `2000'"),
        "{seen:?}"
    );
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_consoles_converse_the_same() {
    let town = Town::found();
    let typed = "writemode on\nset typed yes\nget typed\nclear typed\nhelp get\n\nexit\n";
    let [original, native] =
        [Console::Original, Console::Native].map(|console| town.converse(console, typed));
    assert_eq!(native, original);
    assert!(native.said.contains("`typed' is `yes'"), "{native:?}");
}

fn tenants_of(console: Console) -> Vec<Shown> {
    let town = Town::found();
    let commands = [
        "configure tenant_mode=optional_experimental",
        "tenant create apple tenant_group=fruit",
        "tenant create apple",
        "tenant create carrot",
        "tenant create pear tenant_group=\"\\xff\"",
        "tenant list",
        "tenant list a b",
        "tenant list a z limit=1 offset=1",
        "tenant get apple JSON",
        "tenant getId 2",
        "tenant configure carrot tenant_group=vegetable",
        "tenant configure apple unset tenant_group",
        "tenantgroup list",
        "tenantgroup get vegetable JSON",
        "tenant rename carrot beetroot",
        "writemode on; usetenant beetroot; set color red; get color; defaulttenant; get color",
        "tenant delete beetroot",
        "tenant lock beetroot w 0123456789abcdef0123456789abcdef",
        "writemode on; usetenant beetroot; clear color",
        "tenant unlock beetroot 0123456789abcdef0123456789abcdef",
        "writemode on; usetenant beetroot; clear color",
        "tenant delete beetroot",
        "usetenant beetroot",
        "deletetenant apple",
        "tenant list",
        "metacluster status",
    ];
    let commands = commands.iter();
    commands
        .map(|commands| town.ask(console, commands))
        .collect()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_consoles_manage_tenants_the_same() {
    let [original, native] = [Console::Original, Console::Native].map(tenants_of);
    assert_eq!(native, original);
    let used = &native[15];
    assert!(used.said.contains("`color' is `red'"), "{used:?}");
    assert!(used.said.contains("`color': not found"), "{used:?}");
}

fn version(town: &Town) -> String {
    let mut asking = town.start(Console::Original);
    let output = asking.args(["--exec", "getversion"]).output().unwrap();
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_consoles_follow_the_same_changes() {
    let town = Town::found();
    let commands = [
        "changefeed",
        "changefeed list",
        "changefeed register feed z a",
        "changefeed stop feed",
        "changefeed destroy feed",
        "changefeed stream feed 1 2",
        "changefeed pop feed 1",
        "changefeed register feed a z",
        "changefeed register feed a y",
        "changefeed list",
    ];
    commands.iter().for_each(|commands| town.agree(commands));
    let writes = "writemode on; set a1 one; set zz outside; begin; set b 2; set c 3; commit";
    let clears = "writemode on; clear b; clearrange a c; set d \\xff\\x00";
    [writes, clears].iter().for_each(|commands| {
        town.ask(Console::Native, commands);
    });
    let seen = version(&town);
    let stream = format!("changefeed stream feed 0 {seen}");
    town.agree(&stream);
    let followed = town.ask(Console::Native, &stream);
    let is_shown = |line: &str| followed.said.contains(line);
    assert!(is_shown("code: SetValue param1: a1 param2: one"));
    assert!(is_shown("code: ClearRange param1: a param2: c"));
    assert!(!followed.said.contains("outside"));
    let endings = [
        &format!("changefeed pop feed {seen}"),
        &stream,
        "changefeed stop feed",
        "changefeed destroy feed",
        "changefeed list",
    ];
    endings.iter().for_each(|commands| town.agree(commands));
}
