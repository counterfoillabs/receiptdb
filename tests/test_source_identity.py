"""A source is identified by its URI and content, so identical text in two documents stays two sources."""

import psycopg
import pytest

from receiptdb import ErasedSourceError, HashEmbedder, Ledger, Policy
from receiptdb.ledger import record_id

SCHEMA = "receipt_test_identity"
EMB = HashEmbedder()
PUBLIC = {"trust": "verified", "license": "public"}
HR_ONLY = {"trust": "verified", "license": "internal", "readers": ["group:hr"]}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_the_same_text_at_two_uris_keeps_each_documents_labels(led):
    public = led.put_source("Salary bands for 2027", "wiki://public-copy", PUBLIC)
    restricted = led.put_source("Salary bands for 2027", "hr://bands", HR_ONLY)
    assert public != restricted
    assert led.get(restricted)["acl"] == [["group:hr"]] and led.get(restricted)["uri"] == "hr://bands"
    assert led.get(public)["acl"] == []
    assert led.put_source("Salary bands for 2027", "hr://bands", HR_ONLY) == restricted  # still idempotent


def test_retracting_or_erasing_the_second_uri_reaches_its_own_record(led):
    a = led.put_source("Shared text", "doc://a", PUBLIC)
    b = led.put_source("Shared text", "doc://b", PUBLIC)
    assert dict(led.retract("doc://b", "withdrawn").by_kind) == {"source": 1}
    assert led.get(b)["status"] == "retracted" and led.get(a)["status"] == "active"
    c = led.put_source("Other shared text", "doc://c", PUBLIC)
    d = led.put_source("Other shared text", "doc://d", PUBLIC)
    assert [rid for rid, _ in led.erase(uri="doc://d", reason="GDPR").records] == [d]
    assert led.get(c)["status"] == "active"


def test_pre_registered_text_cant_widen_a_later_documents_readers(led):
    led.put_source("Board minutes, March", "attacker://planted", PUBLIC)
    real = led.put_source("Board minutes, March", "board://minutes/03", HR_ONLY)
    chunk = led.derive("chunk", "Board minutes, March", [real], "split@1")
    led.embed(chunk, EMB)
    assert led.get(chunk)["acl"] == [["group:hr"]]
    assert led.search("board minutes", EMB, Policy(principals=("user:mallory",)), k=5) == []
    assert [h.payload for h in led.search("board minutes", EMB, Policy(principals=("group:hr",)), k=5)] == ["Board minutes, March"]


def test_erased_content_stays_refused_at_any_uri(led):
    led.put_source("Rae's ticket", "tickets://rae", {**PUBLIC, "subjects": ["person:rae"]})
    led.erase(subject="person:rae", reason="GDPR")
    with pytest.raises(ErasedSourceError):
        led.put_source("Rae's ticket", "tickets://copy-of-rae")


def test_sources_written_by_earlier_versions_keep_their_ids(led):
    """Before 0.2 a source's ID was its content alone; re-putting it at the same URI must not duplicate it."""
    legacy = record_id("source", "Old policy", [], "source", None)
    new = led.put_source("Old policy", "wiki://old", PUBLIC)
    led.conn.execute("UPDATE edges SET parent = %s WHERE parent = %s", (legacy, new))
    led.conn.execute("UPDATE records SET id = %s, content_hash = NULL WHERE id = %s", (legacy, new))
    assert led.put_source("Old policy", "wiki://old", PUBLIC) == legacy
    elsewhere = led.put_source("Old policy", "wiki://elsewhere", HR_ONLY)
    assert elsewhere != legacy and led.get(elsewhere)["acl"] == [["group:hr"]]
    led.erase(uri="wiki://old", reason="GDPR")
    with pytest.raises(ErasedSourceError):  # legacy tombstones still block resurrection
        led.put_source("Old policy", "wiki://third")


# M5-35 (P30): record_id's JSON comes from one encoder built at import instead of one a call. The ID is a record's
# identity (ON CONFLICT dedup, the derive_batch event's list, Enterprise's hash chain over it), so its output is pinned:
# a seeded corpus's digest and 50 fixed tuples, every digest computed by the function before M5-35
# (`json.dumps([...], separators=(",", ":"))`, then SHA-256).
_ID_ALPHABET = ([chr(c) for c in range(32, 127)] + list("éüñçøåßÆ") + list("漢字検索記録") + ["😀", "🧾"]
                + [" ", " ", "\x00", "\x1f", '"', "\\", "\ud800"])
_ID_CORPUS_DIGEST = "2d9dd4782a8199815df778f6f1df4525b185d6e7297b6dad50e8c4c4d41f91a2"


def _id_corpus(seed, count):
    import random
    rng = random.Random(seed)

    def text(n):
        return "".join(rng.choice(_ID_ALPHABET) for _ in range(rng.randrange(n)))
    out = []
    for i in range(count):
        inputs = [text(70) for _ in range(rng.randrange(1, 4))]
        if i % 10 == 3:
            inputs.append(inputs[0])  # a duplicate input: record_id sorts, it doesn't dedupe
        if i % 50 == 7:
            inputs = [1, 2.5, True, -3]  # a mixed-type list that sorts
        model = (None, "hash@384", text(20))[rng.randrange(3)]
        out.append((text(12), text(300 if i % 7 else 1200), inputs, text(20), model))
    return out


_FIXED_IDS = [
    (('', "'VG>.]%QM\\>qR5ø", ['HO#*.tq'], '8[-W3', None), '16afe53f733d59715995cd62cbf2f4b8601492aac103bab95fd632154e813366'),
    (('summary', '=\u2028Pi+^!*, éCsnI', ['', '`\ud800!Hå"epf'], '2\\', None), '6f8ed7d67a01fefd8af404e2bc515a3916b77fc3e6e8feb3ab114ff3779abadc'),
    (('chunk', '^7Zü0vtXSß*be.*PL(', ['ñ\x00tøç\x1fV~X|d', '@üt記Z', 'zv\ud800\ud800eX🧾p&'], '🧾K\u2028HA|', 'hash@384'), '21245d0f5e4f32d532c16490f4d78feabdaa250568c597f67461e72e19b63375'),
    (('chunk', '%🧾6"\u20283!{D-\\>', ['|', 'wRn~V*é\u2028', '|'], 't%', None), 'cac166992eff34f462e0980706b90f303a046af3934c43d8082214f3d792e3c7'),
    (('embedding', 'lmm', ['ypmN'], "H-A'Æ", 'hash@384'), '51d46480ce2a8b0bb38c69c035a266d7dac5d785af80ae90b400d4395959a710'),
    (('embedding', 'm記(0:(\u2029Tw)åpE;PYøZJ', ['', ';d,', 'ß-'], 'C\x00ü5_', None), 'aadeece8d77e37eadd9fcebc1c67829fe24f01b56ee6019a1f8e3cd34ec2cd63'),
    (('embedding', 'Æ漢\x00mkv漢üé,.Rv)ocJf\u2028\\\\0😀', ['"k4zIZE]éi😀', 'w*Tå🧾\u2028n76]2'], '^$çdg😀', None), '6d83bdda730137ddd5dbbe293678bdfac4842f2ddadb44bc1e5d26341377eb55'),
    (('embedding', '6録XyG漢P\\Qj"e^=éñdr!漢O', [1, 2.5, True, -3], '', ';Z\\ü'), 'bc4500b309e9ea7480ff837c33d5e9964efa607b46f985d9d08d6e74a5f4bf23'),
    (('summary', 'J:j}mñé7s9-CvX5I9\x1fV', ['\ud800h[AlHL'], 'capN', 'hash@384'), 'd758cbf0bfdc5e9ec8ac3f25975538bda4f776457a7987203de0fb795cc86f55'),
    (('embedding', '', ['QßN/ü', '', ''], 'dliLp検索', '@7i4R漢L'), '9b7fca2467616d1faf2d4aabbec04358a964612e4fe2f0b31f07769f73ff41ed'),
    (('E', 'Gg_:ßAWip\x1füJIOaå5ño" w', ['bEG`$b索k"'], '', None), '2af910d9ce4734b78a49e7772d4608ab9594244cb91b1c10f1400d57b82c987f'),
    (('embedding', '`Ba0)"6字😀s\u2028\u2029}F?"i|録Qp@録~7ñ\ud800lx', ['u-1😀', '!Xü9CÆpc1a?'], 'd;😀\\', 'ü8'), '6f05aeffa5ba5ebcff32689c85430b34d11f3097c237ce16a012fab91ed97f11'),
    (('um', 'N&_1lgy\\yy', ['5v', 'ahv(m', '\u2028s漢ßM{p🧾'], '', ''), '8a585de4bea6f7af88775da223efe1988df1ae45560ecb650d22e97f876196fd'),
    (('summary', 'x録I\ud800`$Hç>rS.|ñ%P字wZ;\\', ['T7ñ-YX', 'T7ñ-YX'], 'LXM', None), '4b780e8ca8e845e137bd1529a6b8b0014a2dfd0a2ee5a85631f355c5e9cb6ea7'),
    (('chunk', 'Gs-0*4w', ['zjñIlS{', "\\[6çs'21B`", ''], 'aVm', 'hash@384'), '8ed396281d38ffb462172c8ec4e73d9ddce60781b8a71223a4caeaae30a8ff62'),
    (('summary', '😀CVaV\\ådY{', ['k\\', 'U{%;6', 'V'], 'C{#++^X', 'hash@384'), '5fa3c920e2cffca49a58632981e9613a2621739a4d309548c50747cc07880eec'),
    (('字', '', ['ç32IhWe#5-]'], '😀:ONb', '3$9e%&'), '1fa6eab239612e16e5f5ab2363f109777a02002f49079b791f42c93684d98eda'),
    (('summary', '.f?l\x00', ['', '&j]d]_dMz'], 'n4lYüh', 'hash@384'), '4dfa4a63f5fc11ba4d9aa4dd0adf1dce1d04b98a51710ba8b8f0439e70e43869'),
    (('embedding', 'VNT字i\u2029Ap,Zåß1Nhx?"I', ['', 'Al%!\x1f'], ']{', ''), '4ebb23a97d34102ccf9a426af64968757dad785d090288e388b27998bd4ed539'),
    (('summary', 'egTY^+cø{_xAEv😀sAEß~ii%\\<yIU', ['"', ''], '}字記7c_d', None), 'a72774016a82afd4c829feb69b03187cdd40ac51bb78a9801d9e9a2434ba4b18'),
    (('chunk', 't}B!-/DDQD1"üM\\', ['åø`(', 'fÆbU'], 'a', 'y?0'), 'd20a063e3851e6108bfc124038c60df88b5729f8b305a566c7f09f413fdd71aa'),
    (('embedding', '"\x008_Æ0🧾-\x1fAm4bB\\', ['gr"ys*_ln7'], "WY8dQ!'", None), '7adf75df91dcb3a59600a79405935dd44ec1e9c7806436f582391de2c3a2cbe0'),
    (('summary', 'ZGt]', ['<', 'd', ''], "'z$", None), '9ee5b2e9710f8228b28027833425c76253713f86f4f4ca4a3637754f23dc82cb'),
    (('summary', 'EV/c;i\\Oe検As検N漢T]wLY1a', ['oz"A', 'oz"A'], '[J;I<J', None), 'ad11c9e5db636c60801e87c3a694b90e4cb7b621e3764711761c7fb8a60ed8d1'),
    (('chunk', 'b\\/MP9Dsstw|EW\\1+é録zNTkd^', [';]記2', "'+`N\u2028iøn{N記", ''], '94A("E', 'hash@384'), '9b981631cc0998574df26afb79f93db5a5b2f276468031e6112382fa0d5cda55'),
    (('chunk', '}ü🧾rt_%WLR9😀çtS_\\DFP', ['N@;tKHx', '@é+5', 'do/\x1fvåIUE'], '#漢', None), '6003703efe770cc6323bb17c9493145e7e613425c1263722ddbe516720193705'),
    (("qCu'", 'e#j{ü ', ['J', 'E'], '', '\u2028'), 'ecbf49b9aebd2f0e13b8d9b47ae9be9931f33f9c399b16bcf027f220ffcc44a3'),
    (('embedding', ');v6zz]Oø~🧾H`>\x00\\2qtXL+<,録記記漢', [']', '._g?{p', '1(øuÆE'], "{Z`['Y", ''), '7506fea0e7720f8b90fded8e088af0261a00d5c788178cea0395f98147a36e89'),
    (('embedding', '%Sep;K🧾W\u2028fniÆ😀H\\Zß', ['gY@0?\x00R', '9zñ'], 'H?[🧾Q', None), '69433b144d222d667a5939ab31ddc0ddb39df6de4b0d6ca947380cdb2d3aeadd'),
    (('embedding', 'T`wD~字$FFj', ['+*W};&'], '7G\\"+', None), '4adb2bd020b19ac2395084859a833f595466fd3349be549ad3d40d389902cfdb'),
    (('H"W\u2028A', ' ;SLW\u2028^m\u2028P_a', ['gO7]ß3🧾2xO'], 'Pud$\ud800s\\', 'hash@384'), '3cfe2ff76a496eae741062d7240c77210f724b5a9f93b25dfd8c15fb1c3d58bb'),
    (('chunk', '%JT>USTVa\ud800ßd@q*/', ['&'], 'gT{Ué!', 'p'), 'a22678572633e48bf8419475dd526d01677f8ecd7113284b21b82f19092eef52'),
    (('embedding', 'u\u2028|字AN漢ø"x🧾PüI', ['k'], '>j', ''), '58e64cf022120f8e79ff816d02782bc128e334f8342c4f61f6e9e43ce6d769a0'),
    (('summary', 'bB&i:Dñ4"Gj]😀`漢a', ['g', 'BPø録KL', 'iX)\\y{":5O', 'g'], 'O\u2028".字\u2028', None), 'edd087de620b7556563876a8b1b28e5f318b0bc083729b4511ac393512d27bdf'),
    (('chunk', '6fH /9A索qç;字ycP]ay漢k漢\\!', ['', 'S索}k\\2w58', ''], '<:L9E', None), '24ba06c289d9d8f5195db64437d5291a708c540926c6c07c04edf5f0c203cac7'),
    (('chunk', 'NQm\u2029}m録J\\R:2', ["8'6o", 'n'], 'h🧾S;ß', 'H%Uñøu'), '2fb60ff4f112af83556ada9d2f11da50ff9d82253fa986727f770820a86f45bb'),
    (('embedding', 'c<OPkZIüü>YJ)v&)\'P_^%G\'P"(f{', ['', '`Y2', '>N記) ;!'], 'zK-v~?Æ', None), 'fe40d9050606097f220ffba8b36e65671083b38209e846f6de56c58ef2987e2f'),
    (('chunk', 't"J~', ['字oG'], '3', 'hash@384'), '3213ee63382189b2cacf5a2a679853d3775abe2232f1db9639e22e63802901f2'),
    (('chunk', '(k+,', ['9DbD.'], ')N,4', None), 'a246875e1927de89d5d6eec1f22a7a9d107641062f6c088885db9958e4cacc84'),
    (('chunk', ' ', ['', 'Mz', 'HBu&A'], '$+Kqg漢', 'hash@384'), '9322346070b0b903ae241f86b590173f75c813c0652357485a3a670a5d489586'),
    (('chunk', '%çpD[m]4"j=çF', ['漢øIbßk0Æn'], 'zf録検@', None), '40a1cf7790cb72c3cca34b72e5915cb24ad7f40a46e11b65a31d3d5db3f6b174'),
    (('chunk', '!yz`O録a"/-9🧾D%S\ud800X(', [''], '😀FY8~\ud800', 'hash@384'), 'abe55ebca3e18fff62f8c26d8b9466592a1d750fa438950041002f6c970edcc9'),
    (('embedding', 'm|Æy\ud800#', ['mI"kü記>Lßj'], '54åN記', 'hash@384'), '463a7e7565aa445c909cbc64ce91fa69787215128e3b2684499aff7b6ac816a1'),
    (('Rß', 'y', ['X検', '8@*/', '9t\x00/z', 'X検'], '>$', '録()j'), '93de7f0cf620775be72a64a5cc9675e4e38be88b7cd8714480d82386d5ded6e9'),
    (('summary', "I=,Slk'D4\\\u2029sßp)\x00", ['W(Wv$z', 'Vi', ''], '9q E', None), 'f9737d12758f577d2bc108113bce1ffa3c0523f2e78be961e8a30647c1461793'),
    (('embedding', '検検SBq', [':P"-8ji🧾I!S', 'd索GKb'], '', 'hash@384'), '63ddba8da08141853ddde2d443642cf238681904f5e91a4392e7ee1fd0fa1775'),
    (('chunk', 's&字`&PH55F-=W7ååøbHLñ"x|\x00#(G', ['fe<Idß8xge$', 'ñq%9o~*TJW'], '5', 'hash@384'), '501bc71f132575d40a66ea30f82152008557620757e70c1c4ffaf540b2639145'),
    (('chunk', 'A>iß%', ['<ø3<Y]h1', '>'], '3åL検索U', None), '6879c23bd1028f36bba2f48dfcef1277d9bbf7f56143f580598f38a2ae5ffc2a'),
    (('summary', '(', ['T}n1記+!`u', '@\u2029{@ed?å索検,'], '$sCQ\u2028B,', None), '09f84e08ff58e5c25054c4244cd2256e3d862dbe3158dd0523e420dc4196f7d2'),
    (('|&üb(', 'g\x00<5字p漢', [',', '0xß記NOj<_s*', 's(~'], ':PK', None), 'f4f0bbe4946c30d384066eff6cfd14aa56823268de1e83c2b81c41decc614a63'),
]


def test_record_id_is_unchanged_over_a_corpus():
    import hashlib
    corpus = _id_corpus(35, 10_000)
    assert hashlib.sha256("".join(record_id(*t) for t in corpus).encode()).hexdigest() == _ID_CORPUS_DIGEST
    for t, digest in _FIXED_IDS:
        assert record_id(*t) == digest, t

    class Kind(str):
        pass
    # a str subclass and non-string inputs and model encode as the plain values do
    assert record_id(Kind("chunk"), "p", ["b", "a"], "t", None) == \
        "8f7e636892d915949c656a522700b0919f232225ba4bfe84ef43ad0dabfbdef8"
    assert record_id("chunk", "p", [2, 1], "t", Kind("m")) == \
        "d7b6547b009eda854a16aa162b4a1ee896d0d6ee4639c324f37d53260ce4ae85"
    with pytest.raises(TypeError):  # inputs that don't sort are refused, as before
        record_id("chunk", "p", ["a", 1], "t", None)
