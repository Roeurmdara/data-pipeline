import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_squared_error
from sklearn.model_selection import cross_val_score

# 1. Create the dataset
df = pd.DataFrame({
    'Ad_Spend': [10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60, 65, 70, 75, 80],
    'Sales':    [165, 190, 210, 235, 250, 280, 305, 320, 350, 365, 395, 410, 440, 460, 485]
})

X = df[['Ad_Spend']]
y = df['Sales']

# 2. Calculate Train MSE (fit on all 15 rows)
model = LinearRegression()
model.fit(X, y)
y_pred = model.predict(X)
train_mse = mean_squared_error(y, y_pred)

# 3. Evaluate using 5-Fold Cross-Validation
neg_mse_scores = cross_val_score(
    LinearRegression(), X, y, cv=5, scoring='neg_mean_squared_error'
)
fold_mses = -neg_mse_scores

# 4. Print results
print(f"Train MSE    : {train_mse:.2f}")
print("MSE per Fold :", [round(x, 2) for x in fold_mses])
print(f"5-Fold CV MSE: {fold_mses.mean():.2f}")