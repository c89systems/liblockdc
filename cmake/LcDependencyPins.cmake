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

set(LOCKDC_LONEJSON_VERSION 0.53.1)
set(_lockdc_lonejson_archive liblonejson)
set(_lockdc_lonejson_hashes
    cd8b36af506ed9d32aadee112025776830aa45e2bb1f61bd97affda024840eae
    9f3b467128d7b8a71ea9a1987a9e19ea567804044a825dabab42f8d698908e97
    9b63d1043a4be39d8a4b7216ccb42fa9d4dae69f70db4646a0b6b9f9549aa39c
    bf16fbbf64d283f05f766e62f8ac48dfe25901ea594982a76ae4778033334287
    7ad60cf61257bfefc41fe791cd4a5210a2cf6ae6149a9867ecabc3d129be3dbd
    9c83fe6bdc1700c3305b31e961e971b163de1225292f0b7613f11fbdabc89bed
    16d3ba3baf96cf433c78ba205eb972bd1c28a07a55474b41a181f35214ac4e87)

set(LOCKDC_LIBLQL_VERSION 0.5.0)
set(_lockdc_liblql_archive liblql)
set(_lockdc_liblql_hashes
    ccb4ad0814d4d80fe63bda477b14b38a550645e3904af80b90b0e7743f5ac3b2
    974e3cf3be9a8b19f5569f8c8a692a876b5ad5ffe454d8d75f6d4e149170f340
    6b4acea622bc3106244e83ca501bdaf922a7274011cfb50ad3e28679678e2619
    2aae0a3f3113936fa1b44da0b00efa97abd8277e3979d334e57faf4d3c8554a9
    f696a9b28e61499ad34902855c743c0ad17472f998cbc94501ce4aa325d0803c
    c1511378a08803774c59502db4cb9fc87e8b117f95781cceca7ca5bb72208672
    3ea403e8cf0d778a04f15b686227efb94820e5b4d592f25925c495d9fafb4b60)

set(LOCKDC_PSLOG_VERSION 0.13.0)
set(_lockdc_pslog_archive libpslog)
set(_lockdc_pslog_hashes
    3fa68da666c70470f0f09041b05561f807cd241fae30421410033932d2b8c1c4
    c195881181b1cbe08acb705ab91a8cd0e8cabe470c9fdb391b40820529836f80
    d15b172c076324c05d7596cb7b01ba036c2d1aeb0eb7264bd4e77cc6c103c71f
    44c295a5ade15ce30dcbca6ba7775b6ea521560941306312e33bbbfade2f8059
    55bfb03089697d01abfad14bb631c6cc69bfc361f09e8e0064bba1f48c086290
    5ba1d3c16f864a3c6010ece642b6ecaa85273c2ba282d72856c9e7af6ac6320e
    7f3b8e89f7f1a3ac27d47cb92aa68c4989ed4c8cdb51c80c81692412ba75cacb)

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
