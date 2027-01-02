use oci_spec::runtime::{ProcessBuilder, Spec};
use test_framework::{Test, TestGroup, TestResult};

use crate::utils::test_utils::CreateOptions;
use crate::utils::{base_spec, test_inside_container};

fn get_spec(domainname: &str) -> Spec {
    let mut spec = base_spec();
    spec.set_domainname(Some(domainname.to_string()))
        .set_process(Some(
            ProcessBuilder::default()
                .args(vec![
                    "runtimetest".to_string(),
                    "domainname_test".to_string(),
                ])
                .build()
                .expect("error in creating process config"),
        ));
    spec
}

fn set_domainname_test() -> TestResult {
    let spec = get_spec("domainname");
    test_inside_container(&spec, &CreateOptions::default(), &|_| Ok(()))
}

pub fn get_domainname_tests() -> TestGroup {
    let mut tg = TestGroup::new("domainname_test");
    tg.set_rootless();
    let set_domainname_test = Test::new("set_domainname_test", Box::new(set_domainname_test));
    tg.add(vec![Box::new(set_domainname_test)]);

    tg
}

test_framework::register_test_group!(get_domainname_tests);
