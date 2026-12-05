using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.Expressions;

namespace DynamoDbLite.Tests.Expressions;

public sealed class UpdateExpressionTests
{
    // ── Clause order ───────────────────────────────────────────────────

    [Theory]
    [InlineData("DELETE s :v REMOVE x")]
    [InlineData("REMOVE x DELETE s :v")]
    [InlineData("ADD n :one REMOVE x SET y = :y DELETE s :v")]
    public void Clauses_InAnyOrder_AllApply(string expression)
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["s"] = new() { SS = ["a", "b"] },
            ["x"] = new() { S = "gone" },
            ["n"] = new() { N = "1" },
        };
        var ast = UpdateExpressionParser.Parse(expression);
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue>
            {
                [":v"] = new() { SS = ["a"] },
                [":one"] = new() { N = "1" },
                [":y"] = new() { S = "set" },
            });

        Assert.Equal(["b"], result["s"].SS);
        Assert.False(result.ContainsKey("x"));
    }

    [Theory]
    [InlineData("REMOVE x REMOVE s", "REMOVE")]
    [InlineData("SET a = :v DELETE s :v SET b = :v", "SET")]
    public void Clause_Repeated_Throws(string expression, string clause)
    {
        var ex = Assert.Throws<AmazonDynamoDBException>(() => UpdateExpressionParser.Parse(expression));

        Assert.Equal($"Invalid UpdateExpression: The \"{clause}\" section can only be used once in an update expression;", ex.Message);
    }

    // ── SET ─────────────────────────────────────────────────────────────

    [Fact]
    public void Set_SimpleValue_SetsAttribute()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET #n = :val");
        var (result, modifiedKeys) = UpdateExpressionEvaluator.Apply(
            ast, item,
            new Dictionary<string, string> { ["#n"] = "name" },
            new Dictionary<string, AttributeValue> { [":val"] = new() { S = "Bob" } });

        Assert.Equal("Bob", result["name"].S);
        Assert.Contains("name", modifiedKeys);
    }

    [Fact]
    public void Set_MultipleAttributes_SetsAll()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET #n = :name, age = :age");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item,
            new Dictionary<string, string> { ["#n"] = "name" },
            new Dictionary<string, AttributeValue>
            {
                [":name"] = new() { S = "Charlie" },
                [":age"] = new() { N = "25" }
            });

        Assert.Equal("Charlie", result["name"].S);
        Assert.Equal("25", result["age"].N);
    }

    [Fact]
    public void Set_ArithmeticAdd_IncrementsNumber()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET age = age + :inc");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":inc"] = new() { N = "5" } });

        Assert.Equal("35", result["age"].N);
    }

    [Fact]
    public void Set_ArithmeticSubtract_DecrementsNumber()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET age = age - :dec");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":dec"] = new() { N = "5" } });

        Assert.Equal("25", result["age"].N);
    }

    [Fact]
    public void Set_IfNotExists_UsesDefault_WhenNotPresent()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET score = if_not_exists(score, :default)");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":default"] = new() { N = "0" } });

        Assert.Equal("0", result["score"].N);
    }

    [Fact]
    public void Set_IfNotExists_UsesExisting_WhenPresent()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET age = if_not_exists(age, :default)");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":default"] = new() { N = "0" } });

        Assert.Equal("30", result["age"].N);
    }

    [Fact]
    public void Set_ListAppend_ConcatenatesLists()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["entries"] = new() { L = [new() { S = "a" }] }
        };

        var ast = UpdateExpressionParser.Parse("SET entries = list_append(entries, :newItems)");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue>
            {
                [":newItems"] = new() { L = [new() { S = "b" }, new() { S = "c" }] }
            });

        Assert.Equal(3, result["entries"].L.Count);
        Assert.Equal("a", result["entries"].L[0].S);
        Assert.Equal("b", result["entries"].L[1].S);
        Assert.Equal("c", result["entries"].L[2].S);
    }

    // ── REMOVE ─────────────────────────────────────────────────────────

    [Fact]
    public void Remove_ExistingAttribute_RemovesIt()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("REMOVE #n");
        var (result, modifiedKeys) = UpdateExpressionEvaluator.Apply(
            ast, item,
            new Dictionary<string, string> { ["#n"] = "name" }, null);

        Assert.False(result.ContainsKey("name"));
        Assert.Contains("name", modifiedKeys);
    }

    [Fact]
    public void Remove_MultipleAttributes_RemovesAll()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("REMOVE #n, age");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item,
            new Dictionary<string, string> { ["#n"] = "name" }, null);

        Assert.False(result.ContainsKey("name"));
        Assert.False(result.ContainsKey("age"));
    }

    // ── ADD ─────────────────────────────────────────────────────────────

    [Fact]
    public void Add_Number_IncrementsExistingValue()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("ADD age :inc");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":inc"] = new() { N = "10" } });

        Assert.Equal("40", result["age"].N);
    }

    [Fact]
    public void Add_Number_CreatesIfNotExists()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("ADD score :val");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":val"] = new() { N = "100" } });

        Assert.Equal("100", result["score"].N);
    }

    [Fact]
    public void Add_StringSet_UnionsElements()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["tags"] = new() { SS = ["a", "b"] }
        };

        var ast = UpdateExpressionParser.Parse("ADD tags :newTags");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue>
            {
                [":newTags"] = new() { SS = ["b", "c"] }
            });

        Assert.Equal(3, result["tags"].SS.Count);
        Assert.Contains("a", result["tags"].SS);
        Assert.Contains("b", result["tags"].SS);
        Assert.Contains("c", result["tags"].SS);
    }

    [Fact]
    public void Add_MismatchedType_Throws()
    {
        // ADD a number set onto an attribute stored as a string set. Real DynamoDB
        // rejects the operand-type mismatch rather than overwriting the attribute.
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["tags"] = new() { SS = ["a", "b"] }
        };

        var ast = UpdateExpressionParser.Parse("ADD tags :nums");
        var ex = Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionEvaluator.Apply(
                ast, item, null,
                new Dictionary<string, AttributeValue> { [":nums"] = new() { NS = ["1", "2"] } }));

        Assert.Contains("incorrect data type", ex.Message, StringComparison.Ordinal);

        // The original set must be left intact — no partial overwrite.
        Assert.Equal(["a", "b"], item["tags"].SS.OrderBy(static s => s, StringComparer.Ordinal));
    }

    // ── DELETE ──────────────────────────────────────────────────────────

    [Fact]
    public void Delete_StringSet_RemovesElements()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["tags"] = new() { SS = ["a", "b", "c"] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE tags :removeTags");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue>
            {
                [":removeTags"] = new() { SS = ["b"] }
            });

        Assert.Equal(2, result["tags"].SS.Count);
        Assert.Contains("a", result["tags"].SS);
        Assert.Contains("c", result["tags"].SS);
    }

    // ── Empty container path resolution ────────────────────────────────

    [Fact]
    public void Set_ThroughEmptyMap_SetsValue()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["a"] = new() { M = [] },
        };

        var ast = UpdateExpressionParser.Parse("SET a.b = :val");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":val"] = new() { S = "hello" } });

        Assert.Equal("hello", result["a"].M["b"].S);
    }

    [Fact]
    public void Remove_ThroughEmptyMap_NoOp()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["a"] = new() { M = [] },
        };

        var ast = UpdateExpressionParser.Parse("REMOVE a.b");
        var (result, _) = UpdateExpressionEvaluator.Apply(ast, item, null, null);

        Assert.Empty(result["a"].M);
    }

    // ── list_append validation ──────────────────────────────────────────

    [Fact]
    public void Set_ListAppend_NonListFirstOperand_Throws()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["entries"] = new() { L = [new() { S = "a" }] },
        };

        var ast = UpdateExpressionParser.Parse("SET entries = list_append(:val, entries)");
        var ex = Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionEvaluator.Apply(
                ast, item, null,
                new Dictionary<string, AttributeValue> { [":val"] = new() { S = "not-a-list" } }));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Contains("list_append", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Set_ListAppend_NonListSecondOperand_Throws()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["entries"] = new() { L = [new() { S = "a" }] },
        };

        var ast = UpdateExpressionParser.Parse("SET entries = list_append(entries, :val)");
        var ex = Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionEvaluator.Apply(
                ast, item, null,
                new Dictionary<string, AttributeValue> { [":val"] = new() { N = "42" } }));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Contains("list_append", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Set_ListAppend_BothNonList_Throws()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
        };

        var ast = UpdateExpressionParser.Parse("SET entries = list_append(:a, :b)");
        var ex = Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionEvaluator.Apply(
                ast, item, null,
                new Dictionary<string, AttributeValue>
                {
                    [":a"] = new() { S = "not-a-list" },
                    [":b"] = new() { N = "42" },
                }));

        Assert.Equal("ValidationException", ex.ErrorCode);
        Assert.Contains("list_append", ex.Message, StringComparison.Ordinal);
    }

    // ── Combined clauses ───────────────────────────────────────────────

    [Fact]
    public void SetAndRemove_Combined_AppliesBoth()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("SET age = :age REMOVE #n");
        var (result, modifiedKeys) = UpdateExpressionEvaluator.Apply(
            ast, item,
            new Dictionary<string, string> { ["#n"] = "name" },
            new Dictionary<string, AttributeValue> { [":age"] = new() { N = "31" } });

        Assert.Equal("31", result["age"].N);
        Assert.False(result.ContainsKey("name"));
        Assert.Contains("age", modifiedKeys);
        Assert.Contains("name", modifiedKeys);
    }

    // ── ADD on number/binary sets ──────────────────────────────────────

    [Fact]
    public void Add_NumberSet_UnionsValues()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["nums"] = new() { NS = ["1", "2"] }
        };

        var ast = UpdateExpressionParser.Parse("ADD nums :more");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":more"] = new() { NS = ["2", "3"] } });

        Assert.Equal(3, result["nums"].NS.Count);
        Assert.Contains("1", result["nums"].NS);
        Assert.Contains("2", result["nums"].NS);
        Assert.Contains("3", result["nums"].NS);
    }

    [Fact]
    public void Add_BinarySet_UnionsValues_DedupedByContent()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["blobs"] = new() { BS = [new MemoryStream([0x01]), new MemoryStream([0x02])] }
        };

        var ast = UpdateExpressionParser.Parse("ADD blobs :more");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue>
            {
                [":more"] = new() { BS = [new MemoryStream([0x02]), new MemoryStream([0x03])] }
            });

        Assert.Equal(3, result["blobs"].BS.Count);
        Assert.Contains(result["blobs"].BS, b => b.ToArray().SequenceEqual([(byte)0x01]));
        Assert.Contains(result["blobs"].BS, b => b.ToArray().SequenceEqual([(byte)0x02]));
        Assert.Contains(result["blobs"].BS, b => b.ToArray().SequenceEqual([(byte)0x03]));
    }

    // ── DELETE on number/binary sets ───────────────────────────────────

    [Fact]
    public void Delete_NumberSet_RemovesValues()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["nums"] = new() { NS = ["1", "2", "3"] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE nums :rm");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":rm"] = new() { NS = ["2"] } });

        Assert.Equal(2, result["nums"].NS.Count);
        Assert.Contains("1", result["nums"].NS);
        Assert.Contains("3", result["nums"].NS);
    }

    [Fact]
    public void Delete_BinarySet_RemovesValues_ByContent()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["blobs"] = new() { BS = [new MemoryStream([0x01]), new MemoryStream([0x02]), new MemoryStream([0x03])] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE blobs :rm");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":rm"] = new() { BS = [new MemoryStream([0x02])] } });

        Assert.Equal(2, result["blobs"].BS.Count);
        Assert.Contains(result["blobs"].BS, b => b.ToArray().SequenceEqual([(byte)0x01]));
        Assert.Contains(result["blobs"].BS, b => b.ToArray().SequenceEqual([(byte)0x03]));
    }

    [Theory]
    [InlineData("SS")]
    [InlineData("NS")]
    [InlineData("BS")]
    public void Delete_AllElements_RemovesAttribute(string setType)
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["s"] = OneElementSet(setType)
        };

        var ast = UpdateExpressionParser.Parse("DELETE s :rm");
        var (result, modifiedKeys) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":rm"] = OneElementSet(setType) });

        Assert.False(result.ContainsKey("s"));
        Assert.Contains("s", modifiedKeys);
    }

    [Fact]
    public void Delete_AllElements_NestedPath_RemovesAttributeAndKeepsParentMap()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["m"] = new() { M = new() { ["n"] = new() { NS = ["1", "2"] } } }
        };

        var ast = UpdateExpressionParser.Parse("DELETE m.n :rm");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":rm"] = new() { NS = ["1", "2"] } });

        Assert.Empty(result["m"].M);
    }

    [Fact]
    public void Delete_AllElementsOfListElementSets_RemovesElementsByOriginalIndex()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["l"] = new() { L = [new() { SS = ["a"] }, new() { SS = ["b"] }, new() { SS = ["c"] }] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE l[0] :a, l[1] :b");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":a"] = new() { SS = ["a"] }, [":b"] = new() { SS = ["b"] } });

        var remaining = Assert.Single(result["l"].L);
        Assert.Equal(["c"], remaining.SS);
    }

    [Fact]
    public void Delete_AllElementsOfOneListElementSet_RemovesThatElement()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["l"] = new() { L = [new() { SS = ["a"] }, new() { SS = ["b"] }, new() { SS = ["c"] }] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE l[0] :a");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":a"] = new() { SS = ["a"] } });

        Assert.Equal(["b", "c"], result["l"].L.Select(static v => v.SS.Single()));
    }

    [Fact]
    public void Delete_WithInitializedCollections_DetectsSetTypeByContent()
    {
        // AWSConfigs.InitializeCollections leaves every collection non-null.
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["tags"] = new() { SS = [], NS = ["1", "2"], BS = [] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE tags :rm");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":rm"] = new() { SS = [], NS = ["1"], BS = [] } });

        Assert.Equal(["2"], result["tags"].NS);
    }

    [Fact]
    public void Delete_MismatchedSetType_Throws()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["s"] = new() { SS = ["a"] }
        };

        var ast = UpdateExpressionParser.Parse("DELETE s :n");
        var ex = Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionEvaluator.Apply(
                ast, item, null,
                new Dictionary<string, AttributeValue> { [":n"] = new() { NS = ["1"] } }));

        Assert.Equal("An operand in the update expression has an incorrect data type", ex.Message);
        Assert.Equal(["a"], item["s"].SS);
    }

    [Fact]
    public void Remove_MultipleListIndexes_ResolvesAgainstOriginalList()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["l"] = new() { L = [new() { S = "x" }, new() { S = "y" }, new() { S = "z" }] }
        };

        var ast = UpdateExpressionParser.Parse("REMOVE l[0], l[1]");
        var (result, _) = UpdateExpressionEvaluator.Apply(ast, item, null, null);

        var remaining = Assert.Single(result["l"].L);
        Assert.Equal("z", remaining.S);
    }

    private static AttributeValue OneElementSet(string setType) => setType switch
    {
        "SS" => new() { SS = ["a"] },
        "NS" => new() { NS = ["1"] },
        _ => new() { BS = [new MemoryStream([0x01])] }
    };

    [Fact]
    public void Delete_OnMissingPath_NoOp()
    {
        var item = CreateTestItem();
        var ast = UpdateExpressionParser.Parse("DELETE absent :v");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { SS = ["x"] } });

        Assert.False(result.ContainsKey("absent"));
        Assert.Equal("Alice", result["name"].S);
    }

    // ── List-index path support ────────────────────────────────────────

    [Fact]
    public void Set_ListIndex_AssignsAtIndex()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["entries"] = new() { L = [new() { S = "a" }, new() { S = "b" }, new() { S = "c" }] }
        };

        var ast = UpdateExpressionParser.Parse("SET entries[1] = :v");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "B" } });

        Assert.Equal(3, result["entries"].L.Count);
        Assert.Equal("a", result["entries"].L[0].S);
        Assert.Equal("B", result["entries"].L[1].S);
        Assert.Equal("c", result["entries"].L[2].S);
    }

    [Fact]
    public void Set_ListIndex_AutoExtends_WithNullPlaceholders()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["entries"] = new() { L = [new() { S = "a" }] }
        };

        var ast = UpdateExpressionParser.Parse("SET entries[3] = :v");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "X" } });

        Assert.Equal(4, result["entries"].L.Count);
        Assert.Equal("a", result["entries"].L[0].S);
        Assert.True(result["entries"].L[1].NULL);
        Assert.True(result["entries"].L[2].NULL);
        Assert.Equal("X", result["entries"].L[3].S);
    }

    [Fact]
    public void Remove_ListIndex_RemovesElement()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["entries"] = new() { L = [new() { S = "a" }, new() { S = "b" }, new() { S = "c" }] }
        };

        var ast = UpdateExpressionParser.Parse("REMOVE entries[1]");
        var (result, _) = UpdateExpressionEvaluator.Apply(ast, item, null, null);

        Assert.Equal(2, result["entries"].L.Count);
        Assert.Equal("a", result["entries"].L[0].S);
        Assert.Equal("c", result["entries"].L[1].S);
    }

    [Fact]
    public void Set_NestedListIndex_AssignsAtIndex()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["nested"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["child"] = new() { L = [new() { S = "a" }, new() { S = "b" }] }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("SET nested.child[0] = :v");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "A" } });

        Assert.Equal("A", result["nested"].M["child"].L[0].S);
        Assert.Equal("b", result["nested"].M["child"].L[1].S);
    }

    [Fact]
    public void Set_ListIndex_OnNonListValue_ThrowsValidation()
    {
        // `a.b` exists but is a map, not a list — indexing it must reject, not NullReferenceException.
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["a"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["b"] = new() { M = [] }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("SET a.b[0] = :v");

        var ex = Assert.Throws<AmazonDynamoDBException>(() => UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "X" } }));

        Assert.Contains("document path", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Set_IntermediateListIndex_OnNonListValue_ThrowsValidation()
    {
        // `a.b` is a map; `a.b[0].c` hits a non-list at an intermediate path element.
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["a"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["b"] = new() { M = [] }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("SET a.b[0].c = :v");

        var ex = Assert.Throws<AmazonDynamoDBException>(() => UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "X" } }));

        Assert.Contains("document path", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Remove_NestedListIndex_RemovesElement()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" },
            ["nested"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["child"] = new() { L = [new() { S = "a" }, new() { S = "b" }, new() { S = "c" }] }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("REMOVE nested.child[1]");
        var (result, _) = UpdateExpressionEvaluator.Apply(ast, item, null, null);

        Assert.Equal(2, result["nested"].M["child"].L.Count);
        Assert.Equal("a", result["nested"].M["child"].L[0].S);
        Assert.Equal("c", result["nested"].M["child"].L[1].S);
    }

    [Fact]
    public void Set_NestedMapPath_CreatesIntermediateMaps()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["PK"] = new() { S = "USER#1" }
        };

        var ast = UpdateExpressionParser.Parse("SET nested.deep.field = :v");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "found" } });

        Assert.True(result.ContainsKey("nested"));
        Assert.NotNull(result["nested"].M);
        Assert.True(result["nested"].M.ContainsKey("deep"));
        Assert.Equal("found", result["nested"].M["deep"].M["field"].S);
    }

    // ── Reserved-word rejection ────────────────────────────────────────

    [Fact]
    public void Reserved_TopLevelIdentifier_Throws()
    {
        var ex = Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionParser.Parse("SET name = :v"));

        Assert.Contains("UpdateExpression", ex.Message, StringComparison.Ordinal);
        Assert.Contains("reserved keyword", ex.Message, StringComparison.Ordinal);
        Assert.Contains("name", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Reserved_NestedPathElement_Throws() =>
        Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionParser.Parse("SET a.status = :v"));

    [Fact]
    public void Reserved_CaseInsensitive_Throws() =>
        Assert.Throws<AmazonDynamoDBException>(() =>
            UpdateExpressionParser.Parse("SET NaMe = :v"));

    [Fact]
    public void Reserved_EscapedViaExpressionAttributeName_Allowed()
    {
        var ast = UpdateExpressionParser.Parse("SET #n = :v");

        _ = Assert.Single(ast.Sets);
    }

    [Fact]
    public void Set_IntermediateListIndex_ThenAttribute_UpdatesField()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["a"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["b"] = new()
                    {
                        L =
                        [
                            new() { M = new Dictionary<string, AttributeValue> { ["c"] = new() { S = "old0" } } },
                            new() { M = new Dictionary<string, AttributeValue> { ["c"] = new() { S = "old1" } } },
                            new() { M = new Dictionary<string, AttributeValue> { ["c"] = new() { S = "old2" } } }
                        ]
                    }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("SET a.b[2].c = :v");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item, null,
            new Dictionary<string, AttributeValue> { [":v"] = new() { S = "new2" } });

        Assert.Equal("new2", result["a"].M["b"].L[2].M["c"].S);
        Assert.Equal("old0", result["a"].M["b"].L[0].M["c"].S);
        Assert.Equal("old1", result["a"].M["b"].L[1].M["c"].S);
    }

    [Fact]
    public void Remove_IntermediateListIndex_ThenAttribute_RemovesField()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["a"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["b"] = new()
                    {
                        L =
                        [
                            new() { M = new Dictionary<string, AttributeValue> { ["c"] = new() { S = "v0" } } },
                            new() { M = new Dictionary<string, AttributeValue> { ["c"] = new() { S = "v1" } } }
                        ]
                    }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("REMOVE a.b[1].c");
        var (result, _) = UpdateExpressionEvaluator.Apply(ast, item, null, null);

        Assert.False(result["a"].M["b"].L[1].M.ContainsKey("c"));
        Assert.Equal("v0", result["a"].M["b"].L[0].M["c"].S);
    }

    [Fact]
    public void Remove_IntermediateListIndexOutOfRange_NoOps()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["a"] = new()
            {
                M = new Dictionary<string, AttributeValue>
                {
                    ["b"] = new()
                    {
                        L =
                        [
                            new() { M = new Dictionary<string, AttributeValue> { ["c"] = new() { S = "v0" } } }
                        ]
                    }
                }
            }
        };

        var ast = UpdateExpressionParser.Parse("REMOVE a.b[10].c");
        var (result, _) = UpdateExpressionEvaluator.Apply(ast, item, null, null);

        // List unchanged.
        _ = Assert.Single(result["a"].M["b"].L);
        Assert.Equal("v0", result["a"].M["b"].L[0].M["c"].S);
    }

    [Fact]
    public void Remove_MissingIntermediateAttribute_NoOps()
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["a"] = new() { S = "present" }
        };

        var ast = UpdateExpressionParser.Parse("REMOVE #m.x");
        var (result, _) = UpdateExpressionEvaluator.Apply(
            ast, item,
            new Dictionary<string, string> { ["#m"] = "absent" },
            null);

        Assert.Equal("present", result["a"].S);
        Assert.False(result.ContainsKey("absent"));
    }

    // ── Helpers ─────────────────────────────────────────────────────────

    private static Dictionary<string, AttributeValue> CreateTestItem() =>
        new()
        {
            ["PK"] = new() { S = "USER#1" },
            ["name"] = new() { S = "Alice" },
            ["age"] = new() { N = "30" },
        };
}
