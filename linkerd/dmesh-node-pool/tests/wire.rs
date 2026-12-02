mod support;
use dmesh_node_pool::wire::*;
use http::{HeaderMap, HeaderValue};
use support::*;

#[test]
fn exact_wire_and_uuid_byte_order() {
    let meta = Metadata {
        source: "00112233-4455-6677-8899-aabbccddeeff".parse().unwrap(),
        destination: "ffeeddcc-bbaa-9988-7766-554433221100".parse().unwrap(),
        port: 8080.try_into().unwrap(),
        service: uid(10),
        service_ip: "10.96.0.1".parse().unwrap(),
        service_port: 8080.try_into().unwrap(),
    };
    let mut headers = HeaderMap::new();
    headers.insert("host", HeaderValue::from_static("original.test"));
    meta.insert(&mut headers);
    assert_eq!(headers[SOURCE], "ABEiM0RVZneImaq7zN3u_w");
    assert_eq!(
        headers[DESTINATION],
        "_-7dzLuqmYh3ZlVEMyIRAB-QABEiM0RVZneImQAAAAAACgpgAAEfkA"
    );
    assert_eq!(Metadata::take(&mut headers).unwrap(), meta);
    assert_eq!(headers.len(), 1);
    assert_eq!(headers["host"], "original.test");
    assert_eq!(
        meta.source.to_string(),
        "00112233-4455-6677-8899-aabbccddeeff"
    );
}

#[test]
fn overwrite_all_application_copies() {
    let mut headers = HeaderMap::new();
    for _ in 0..3 {
        headers.append(SOURCE, HeaderValue::from_static("spoofed"));
        headers.append(DESTINATION, HeaderValue::from_static("spoofed"));
    }
    let meta = metadata(1, 3, 8080);
    meta.insert(&mut headers);
    assert_eq!(headers.get_all(SOURCE).iter().count(), 1);
    assert_eq!(headers.get_all(DESTINATION).iter().count(), 1);
    assert_eq!(Metadata::take(&mut headers).unwrap(), meta);
}

#[test]
fn strict_length_alphabet_padding_duplicates_and_unused_bits() {
    for (field, value) in [
        (SOURCE, "ABEiM0RVZneImaq7zN3u_w="),
        (SOURCE, "ABEiM0RVZneImaq7zN3u_x"), // Same decoded bytes, nonzero unused bits.
        (SOURCE, "ABEiM0RVZneImaq7zN3u/w"),
        (SOURCE, "ABEiM0RVZneImaq7zN3u w"),
        (SOURCE, "ABEiM0RVZneImaq7zN3u_w,ABEiM0RVZneImaq7zN3u_w"),
        (SOURCE, ""),
        (DESTINATION, "_-7dzLuqmYh3ZlVEMyIRAAAB="),
        (DESTINATION, "_-7dzLuqmYh3ZlVEMyIRAAAA"), // Port 0.
        (DESTINATION, "_-7dzLuqmYh3ZlVEMyIRAA-A,"),
    ] {
        let mut headers = HeaderMap::new();
        metadata(1, 3, 8080).insert(&mut headers);
        headers.insert(field, HeaderValue::from_str(value).unwrap());
        assert!(Metadata::take(&mut headers).is_err(), "{field}: {value}");
        assert!(headers.is_empty());
    }
    for field in [SOURCE, DESTINATION] {
        let mut headers = HeaderMap::new();
        metadata(1, 3, 8080).insert(&mut headers);
        headers.append(field, headers[field].clone());
        assert_eq!(Metadata::take(&mut headers), Err(Error::Duplicate));
        assert!(headers.is_empty());
        metadata(1, 3, 8080).insert(&mut headers);
        headers.remove(field);
        assert_eq!(Metadata::take(&mut headers), Err(Error::Missing));
        assert!(headers.is_empty());
    }
}

#[test]
fn full_port_range_independent_values_and_trailer_gate() {
    for port in [1, 255, 256, 8080, u16::MAX] {
        let mut headers = HeaderMap::new();
        let meta = metadata(1, 3, port);
        meta.insert(&mut headers);
        assert!(check_no_metadata(&headers).is_err());
        let source = headers[SOURCE].clone();
        metadata(1, 4, port).insert(&mut headers);
        assert_eq!(source, headers[SOURCE]);
        assert_eq!(Metadata::take(&mut headers).unwrap(), metadata(1, 4, port));
        assert!(check_no_metadata(&headers).is_ok());
    }
    for value in [
        "00112233",
        "00112233445566778899aabbccddeeff------",
        "00112233_4455-6677-8899-aabbccddeeff",
        "00112233-4455-6677-8899-aabbccddeefg",
    ] {
        assert!(value.parse::<PodUid>().is_err());
    }
}

#[test]
fn service_binding_is_independent_of_backend_and_legacy_metadata_is_rejected() {
    let first = metadata(1, 3, 8080);
    let mut second = first;
    second.service = uid(11);
    second.service_ip = "10.96.0.2".parse().unwrap();
    let mut headers = HeaderMap::new();
    first.insert(&mut headers);
    let original = headers[DESTINATION].clone();
    second.insert(&mut headers);
    assert_ne!(headers[DESTINATION], original);
    assert_eq!(Metadata::take(&mut headers).unwrap(), second);
    first.insert(&mut headers);
    headers.insert(
        DESTINATION,
        HeaderValue::from_static("_-7dzLuqmYh3ZlVEMyIRAB-Q"),
    );
    assert_eq!(Metadata::take(&mut headers), Err(Error::Encoding));
    assert!(headers.is_empty());
    let zero_port = first;
    // The encoded Service port is checked independently of the backend port.
    zero_port.insert(&mut headers);
    use base64::Engine as _;
    let mut value = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(headers[DESTINATION].as_bytes())
        .unwrap();
    value[38..40].fill(0);
    headers.insert(
        DESTINATION,
        HeaderValue::from_str(&base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value))
            .unwrap(),
    );
    assert_eq!(Metadata::take(&mut headers), Err(Error::Port));
}
