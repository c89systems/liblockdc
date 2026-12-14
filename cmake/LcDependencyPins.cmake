# Build inputs. Installed consumer minimums are declared separately.

set(_lockdc_sdk_targets
    x86_64-linux-gnu
    x86_64-linux-musl
    aarch64-linux-gnu
    aarch64-linux-musl
    armhf-linux-gnu
    armhf-linux-musl
    arm64-apple-darwin)

set(LOCKDC_CPKT_VERSION 0.7.0)
set(_lockdc_cpkt_archive cpkt)
set(_lockdc_cpkt_hashes
    e898960071bc5f30a00f5308d559b60c7495fce442f9d9e1fce54d112a959d84
    8c5de2f414c1c99147e22d9651de600b047299c7d547c53830c3c8fe15d34dbc
    0ba48a8ca621ec9a1045bb2081ec440970695bfcc34aa75683dec8bdaff64e1c
    7146f274e3fbff74b7e1e4c3b3b8276c1c62843f2517f1940a65a17683a17230
    8eb105e3d19328619c8274a64dcfe39df8d00861d0d31ca3dd3b692f21b25734
    7dbdeaa6b4c8180e14fbd3cc9388c81b88015a306ae268cc12468eb775969f15
    b1c0d9eee975a1e30f7395db0bcc42fddcca45cbae6919a2d49b4e42ebbb88d3)

set(LOCKDC_CPKTDB_VERSION 0.4.0)
set(_lockdc_cpktdb_archive cpktdb)
set(_lockdc_cpktdb_hashes
    43bd8e77334c49f07bcf558083fb0ec07fdf55532c92fde6bd536184ec04e327
    3db21f9f88c3d700f0cba3ecaaa939aa43e070a8c3ece9bdeae102c96bb046f8
    e826a183d1815d634af8407de6b531b6b1f9990f98e36ae03b7fe62fc9e1c7c4
    ea6b637afd287539edf5e3ffa7fe8b668ada96ce50a9fd16ce3b435538c01557
    69008b4322869335eff0a6835fa8313c465bc1aa5556c83c39216b8e1833c2a9
    fda1f9d1cf1657fbd3b6af07776920b2d5b380c1b9b1237588f4d6396baf3956
    a29d1123e7c3ca79ebc20c01da0313ba0aeadd5dbe79620bd3a2c497df9b3511)

set(LOCKDC_LONEJSON_VERSION 0.54.0)
set(LOCKDC_LONEJSON_LUA_ROCK_SHA256 004d4c40a7639a4874b2b5cdd073109e24e4971e9a51715960221498de166e90)
set(_lockdc_lonejson_archive liblonejson)
set(_lockdc_lonejson_hashes
    3f6df6f526ca41a38b467b6044b14b147647658ee99918825e389a5c7bd42ebd
    a5c821789c20ffcb2de861baab36eec8c72927747a98f6220ed9e1df02ebd9c7
    d0d83c3ddaf57164ee7b21b3766118fc6925c96ccecd8814a5d4974ef7c7c50e
    199d3af688701dce9dac5b0e0c86768d6b610d6d0a3f0b061008c955c5cf3d01
    409f2169bf240368215ac7f9a30e6e47c8f2a26375e83914fa7b4f473da80dfb
    a786123ac584984cbdf5afe4b7f0df062911e89b60befd7694df2c2c4d3dad5b
    8a77aea82ee59ab40ef609dd258c331c5c9adbea7b862a4ddb5ac9912d3a5eea)

set(LOCKDC_LIBLQL_VERSION 0.6.0)
set(_lockdc_liblql_archive liblql)
set(_lockdc_liblql_hashes
    fbba6885d11f41344e7d01bdf0bafd1f9311939a14807ab482b0c3dd8c382d45
    ce6e5e495866cdceb3a482b80e8f9f7ccbecf4fae9bcf922aa63a5c4b5f314f3
    f59ec003663273f93a3e87697dbfcedf6f81ef151bb56f8ea80bafd6249cc9fc
    039d7747eb384e014006fc107fa95b1e80d06dbc9d89a52b2d91a9d95f1f3e12
    c22e2e4c89d35f8fa709dd064e94ee15bb75cf96518c499b8cb000caa8743a0a
    7d4a1dc86f1f2e77ab5a4c7734ed6a66a854be63f2cd9a8def76035ed8123725
    e29f19cbd3e13180b4066a206f7cae1fe3ac6f2d01dbf3d0b791e5fc0a83ba80)

set(LOCKDC_PSLOG_VERSION 0.14.0)
set(_lockdc_pslog_archive libpslog)
set(_lockdc_pslog_hashes
    c8c586f01227e4516574e02974c91bff875e71b2ff754f9779d8975135e34f46
    2d1ebb42ce42a238d348d4bcb8fa4573ed7c76b69811f1047bf55fd0c7cb0248
    301ecca79f2a56f0709cec4a8a7c63cecee38ce4dde0bca46df920a59bdf62a6
    3fdd2871f2edc78d271110ea8bd1742e750c33b234210149ef2fffc8c6293330
    56a3ab6d045c2761058735bfd9bf1dcef77103dd42e485d4481daa6b4806ccee
    430b76e584c3549ce3b3c4e7ef3d24592119ac4f8aa89b2548279e545e52c897
    ffa83e278fd31ed8b1d952d552f2d69229b666eb90ad4262e6146d7e17ba36af)

function(lockdc_sdk_pin component target)
    list(FIND _lockdc_sdk_targets "${target}" index)
    if(index EQUAL -1 OR NOT DEFINED _lockdc_${component}_hashes)
        message(FATAL_ERROR "Unsupported SDK pin for ${component} on ${target}")
    endif()
    list(GET _lockdc_${component}_hashes ${index} archive_hash)
    string(TOUPPER "${component}" name)
    set(version "${LOCKDC_${name}_VERSION}")
    set(repository "${_lockdc_${component}_archive}")
    if(component STREQUAL "lonejson")
        set(repository lonejson)
    endif()
    set(archive "${_lockdc_${component}_archive}-${version}-${target}.tar.gz")
    set(sdk_archive_name "${archive}" PARENT_SCOPE)
    set(sdk_archive_hash "${archive_hash}" PARENT_SCOPE)
    set(sdk_archive_url "https://github.com/c89systems/${repository}/releases/download/v${version}/${archive}" PARENT_SCOPE)
endfunction()
