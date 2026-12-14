// Exercise a cursor created before the final publication, then force
// each transition of a newly sealed iterator into reverse or seek mode.
template<class Rep>
void movement(const Cmp& cmp) {
  using It = std::unique_ptr<rk::MemTableRep::Iterator>;
  rk::Arena arena;
  Rep target(cmp,&arena,1);
  It empty(target.GetIterator());
  empty->SeekToFirst();
  expect(!empty->Valid());
  Rows history;
  for (unsigned i=0;i<37;++i) {
    string key(i%5==0?142:6,char('a'+i%3));
    rk::PutFixed32(&key,i);
    for (unsigned n : {13U,15U,6U,21U,7U,19U}) {
      history.push_back(encode(key,n,string(i%20,char(i+n))));
      if (n==15) history.push_back(encode(key,n,"",rk::kTypeDeletion));
    }
  }
  std::mt19937_64 rng(92453);
  std::shuffle(history.begin(),history.end(),rng);
  for (auto& row:history) put(target,row);
  auto sorted=[&] {
    Rows out(history.rbegin(),history.rend());
    std::stable_sort(out.begin(),out.end(),[&](const auto& x,const auto& y) {
      return cmp(x.data(),y.data())<0;
    });
    return out;
  };
  It before(target.GetIterator());
  const auto original=sorted();
  history.push_back(encode(user_of(history[7].data()).ToString(),8,"middle"));
  put(target,history.back());
  history.push_back(encode(user_of(history[11].data()).ToString(),44,"newest"));
  put(target,history.back());
  history.push_back(encode("!",99,"new key"));
  put(target,history.back());
  check_order(*before,original);
  target.MarkReadOnly();
  check_order(*before,original);
  auto oracle=sorted();
  expect(oracle.size()==262);
  auto at=[&](const It& it,size_t i) {
    const auto& want=oracle[i];
    expect(it->Valid() && !std::memcmp(want.data(),it->key(),want.size()));
  };
  for (size_t i=0;i<oracle.size();++i) {
    It it(target.GetIterator());
    it->SeekToFirst();
    for (size_t j=0;j<i;++j) it->Next();
    at(it,i);
    it->Prev();
    if (i!=0) {
      at(it,i-1);
      it->Next();
      at(it,i);
    } else {
      expect(!it->Valid());
    }
    it->SeekToFirst();
    at(it,0);
    It direct(target.GetIterator());
    direct->SeekToFirst();
    direct->Next();
    direct->SeekToFirst();
    at(direct,0);
    auto& key=oracle[i];
    const auto seek=rk::GetLengthPrefixedSlice(key.data());
    size_t first=i;
    while (first && cmp(key.data(),oracle[first-1].data())==0) --first;
    direct->Seek(seek,key.data());
    at(direct,first);
    It reverse(target.GetIterator());
    reverse->SeekForPrev(seek,key.data());
    at(reverse,first);
  }
  It end(target.GetIterator());
  end->SeekToFirst();
  for (size_t i=0;i<oracle.size();++i) {
    at(end,i);
    end->Next();
  }
  expect(!end->Valid());
  end->SeekToFirst();
  check_order(*end,oracle);
  rk::Arena other;
  Rep blank(cmp,&other,8);
  blank.MarkReadOnly();
  It none(blank.GetIterator());
  none->SeekToFirst();
  expect(!none->Valid());
  none->SeekToLast();
  expect(!none->Valid());
  std::fprintf(stderr,"switches=262 retained=259\n");
}
