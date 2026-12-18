use crate::{
    described::Described, descriptor::Descriptor, from_reader, from_slice, serialized_size, to_vec,
    Value,
};

fn check(values: Vec<Value>, bytes: &[u8]) {
    let array = Value::Array(values.into());
    assert_eq!(serialized_size(&array).unwrap(), bytes.len());
    assert_eq!(to_vec(&array).unwrap(), bytes);
    decode(array, bytes);
}
fn decode(array: Value, bytes: &[u8]) {
    crate::admission::Scan::new(bytes).all().unwrap();
    assert_eq!(from_slice::<Value>(bytes).unwrap(), array);
    assert_eq!(from_reader::<Value>(bytes).unwrap(), array);
}
fn described(descriptor: Descriptor, value: Value) -> Value {
    Value::Described(Box::new(Described { descriptor, value }))
}

#[test]
fn constructor_once() {
    check(
        vec![Value::String("é".into())],
        &[0xe0, 8, 1, 0xb1, 0, 0, 0, 2, 0xc3, 0xa9],
    );
    check(vec![Value::Null; 5], &[0xe0, 2, 5, 0x40]);
    check(
        vec![
            described(Descriptor::Code(9), Value::Ubyte(1)),
            described(Descriptor::Code(9), Value::Ubyte(2)),
        ],
        &[0xe0, 7, 2, 0, 0x53, 9, 0x50, 1, 2],
    );
    for count in [1u8, 2] {
        let mut wire = vec![0xe0, 18 + count, count, 0, 0xa3, 13];
        wire.extend(b"example.org:x");
        wire.push(0x50);
        wire.extend(1..=count);
        let values = (1..=count)
            .map(|v| described(Descriptor::Name("example.org:x".into()), Value::Ubyte(v)))
            .collect();
        check(values, &wire);
    }
}

fn body(count: u32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = (4 + payload.len() as u32).to_be_bytes().to_vec();
    bytes.extend(count.to_be_bytes());
    bytes.extend(payload);
    bytes
}
#[test]
fn compound_siblings_in_either_order() {
    fn pair(code: u8, small: (Value, Vec<u8>), large: (Value, Vec<u8>)) {
        for (a, b) in [(&small, &large), (&large, &small)] {
            let elements = [&[code][..], &a.1, &b.1].concat();
            let bytes = if elements.len() < 255 {
                [&[0xe0, 1 + elements.len() as u8, 2][..], &elements].concat()
            } else {
                [&[0xf0][..], &body(2, &elements)].concat()
            };
            check(vec![a.0.clone(), b.0.clone()], &bytes);
        }
    }
    let small = (Value::List(vec![Value::Bool(true)]), body(1, &[0x41]));
    pair(0xd0, small.clone(), (Value::List(vec![]), body(0, &[])));
    pair(
        0xd0,
        small,
        (
            Value::List(vec![Value::Bool(false); 300]),
            body(300, &[0x42; 300]),
        ),
    );
    let map = |size: usize| {
        let mut payload = vec![0xa1, 1, b'k'];
        if size == 1 {
            payload.extend([0xa1, 1])
        } else {
            payload.extend([0xb1, 0, 0, 1, 44])
        }
        payload.extend(vec![b'x'; size]);
        let entry = (Value::String("k".into()), Value::String("x".repeat(size)));
        (Value::Map([entry].into_iter().collect()), body(2, &payload))
    };
    pair(0xd1, map(1), map(300));
    let nested = |n: usize| {
        (
            Value::Array(vec![Value::Ubyte(3); n].into()),
            body(n as u32, &[&[0x50][..], &vec![3; n]].concat()),
        )
    };
    pair(0xf0, nested(1), nested(300));
}
#[test]
fn children_decode_their_own_constructors() {
    let lists = vec![
        Value::List(vec![Value::Bool(true)]),
        Value::List(vec![Value::Bool(false)]),
    ];
    decode(
        Value::Array(lists.into()),
        &[0xe0, 8, 2, 0xc0, 2, 1, 0x41, 2, 1, 0x42],
    );
    let map = Value::Map(
        [(Value::String("k".into()), Value::Bool(true))]
            .into_iter()
            .collect(),
    );
    decode(
        Value::Array(vec![map].into()),
        &[0xe0, 8, 1, 0xc1, 5, 2, 0xa1, 1, b'k', 0x41],
    );
    let inner = |v| {
        described(
            Descriptor::Code(2),
            described(Descriptor::Code(3), Value::Ubyte(v)),
        )
    };
    check(
        vec![inner(1), inner(2)],
        &[0xe0, 10, 2, 0, 0x53, 2, 0, 0x53, 3, 0x50, 1, 2],
    );
}

#[test]
fn nested_array_descriptors_share_names_across_elements() {
    let mut bytes = vec![0xe0, 14, 4, 0, 0xa3, 3];
    bytes.extend(b"one");
    bytes.extend([0, 0xa3, 3]);
    bytes.extend(b"two");
    bytes.push(0x40);
    for decoded in [
        from_slice::<Value>(&bytes).unwrap(),
        from_reader::<Value>(&bytes[..]).unwrap(),
    ] {
        assert_eq!(to_vec(&decoded).unwrap(), bytes);
        let Value::Array(values) = decoded else {
            panic!()
        };
        assert_eq!(values.len(), 4);
        let names = |v: &Value| {
            let mut v = v;
            let mut names = Vec::new();
            while let Value::Described(d) = v {
                let Descriptor::Name(name) = &d.descriptor else {
                    panic!()
                };
                names.push(name.clone());
                v = &d.value;
            }
            assert_eq!(v, &Value::Null);
            names
        };
        let first = names(&values[0]);
        assert_eq!(first.len(), 2);
        for v in &values[1..] {
            let other = names(v);
            assert_eq!(first, other);
            assert!(first
                .iter()
                .zip(&other)
                .all(|(a, b)| std::sync::Arc::ptr_eq(a, b)));
        }
    }
}
